mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn uploads_tree_with_metadata() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 50);
    std::fs::write(source.path().join("logo.png"), [0x89, b'P', b'N', b'G']).unwrap();

    let bucket = Arc::new(Bucket::default());
    let config = config(source.path(), serve(Arc::clone(&bucket)).await);
    let uploaded = run(config).await.unwrap();

    assert_eq!(uploaded, 51);

    let objects = bucket.objects.lock().unwrap();
    assert_eq!(objects.len(), 51);

    let page = &objects["deployments/1/en-us/docs/page 7/index.html"];
    assert_eq!(page.content_type, "text/html");
    assert_eq!(page.content_encoding.as_deref(), Some("gzip"));
    assert_eq!(page.cache_control.as_deref(), Some("public, max-age=3600"));
    let mut html = String::new();
    GzDecoder::new(&page.body[..])
        .read_to_string(&mut html)
        .unwrap();
    assert_eq!(html, "<p>page 7</p>".repeat(50));

    let logo = &objects["deployments/1/logo.png"];
    assert_eq!(logo.content_type, "image/png");
    assert_eq!(logo.content_encoding, None);
    assert_eq!(&logo.body[..], [0x89, b'P', b'N', b'G']);

    // Computed over the stored (gzipped) bytes.
    for (key, object) in objects.iter() {
        let expected = STANDARD.encode(crc32c::crc32c(&object.body).to_be_bytes());
        assert_eq!(
            object.hash.as_deref(),
            Some(format!("crc32c={expected}").as_str()),
            "{key}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_when_uploads_are_rejected() {
    struct Case {
        status: StatusCode,
        expected: &'static str,
    }
    let cases = [
        Case {
            status: StatusCode::UNAUTHORIZED,
            expected: "401 Unauthorized",
        },
        Case {
            status: StatusCode::NOT_FOUND,
            expected: "404 Not Found",
        },
        Case {
            status: StatusCode::SERVICE_UNAVAILABLE,
            expected: "503 Service Unavailable",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            reject_all_with: Some(case.status),
            ..Default::default()
        });
        let config = config(source.path(), serve(Arc::clone(&bucket)).await);
        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.status);
        assert!(bucket.objects.lock().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_when_source_is_a_file() {
    let source = tempfile::tempdir().unwrap();
    let file = source.path().join("index.html");
    std::fs::write(&file, "<p>hi</p>").unwrap();

    let bucket = Arc::new(Bucket::default());
    let error = format!(
        "{:#}",
        run(config(&file, serve(Arc::clone(&bucket)).await))
            .await
            .unwrap_err()
    );

    assert!(error.contains("is not a directory"), "{error}");
    assert!(bucket.objects.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn uploads_symlinked_files() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    std::fs::write(target.path().join("real.txt"), "linked").unwrap();
    std::os::unix::fs::symlink(
        target.path().join("real.txt"),
        source.path().join("link.txt"),
    )
    .unwrap();

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.compression = Compression::None;
    let uploaded = run(config).await.unwrap();

    assert_eq!(uploaded, 1);
    let objects = bucket.objects.lock().unwrap();
    assert_eq!(&objects["deployments/1/link.txt"].body[..], b"linked");
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_content_length_for_empty_files() {
    struct Case {
        compression: Compression,
        file: &'static str,
    }
    let cases = [
        Case {
            compression: Compression::None,
            file: "empty.css",
        },
        // Already-compressed formats are never gzipped.
        Case {
            compression: Compression::Gzip(6),
            file: "empty.png",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        std::fs::write(source.path().join(case.file), "").unwrap();

        let bucket = Arc::new(Bucket::default());
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.compression = case.compression;
        run(config).await.unwrap();

        let objects = bucket.objects.lock().unwrap();
        let object = &objects[&format!("deployments/1/{}", case.file)];
        assert_eq!(object.content_length.as_deref(), Some("0"), "{}", case.file);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stops_spawning_uploads_once_aborted() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 20);
    let bucket = Arc::new(Bucket {
        reject_all_with: Some(StatusCode::FORBIDDEN),
        ..Default::default()
    });
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    // With room for every file, all are spawned before the first 403 arrives.
    config.concurrency = 2;

    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("of 20 uploads failed"), "{error}");
    assert!(!error.contains("20 of 20"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_on_unusable_endpoints() {
    struct Case {
        name: &'static str,
        endpoint: String,
        expected: &'static str,
    }
    let cases = [
        Case {
            name: "cannot be a base",
            endpoint: "mailto:storage@example.com".into(),
            expected: "cannot be a base URL",
        },
        // Windows keeps retrying a refused connect for ~2s, past the request timeout.
        #[cfg(not(windows))]
        Case {
            name: "connection refused",
            endpoint: serve_broken(Broken::Refused).await,
            expected: "tcp connect error",
        },
        Case {
            name: "no response",
            endpoint: serve_broken(Broken::Silent).await,
            expected: "operation timed out",
        },
        Case {
            name: "connection closed",
            endpoint: serve_broken(Broken::Closed).await,
            expected: "connection closed before message completed",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 1);
        let mut config = config(source.path(), case.endpoint);
        config.timeout = Duration::from_millis(200);

        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.name);
    }
}
