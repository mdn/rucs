mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn uploads_tree_with_metadata() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 50);
    std::fs::write(source.path().join("logo.png"), [0x89, b'P', b'N', b'G']).unwrap();
    let stats_dir = tempfile::tempdir().unwrap();
    let stats_file = stats_dir.path().join("stats.csv");

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.stats_file = Some(stats_file.clone());
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 51);
    assert_eq!(summary.upload.failed, 0);
    assert_eq!(summary.upload.retries, 0);
    assert!(summary.upload.wire_bytes < summary.upload.raw_bytes);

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

    let csv = std::fs::read_to_string(&stats_file).unwrap();
    assert!(csv.starts_with("elapsed_s,files,files_per_s,wire_mb_per_s,raw_mb_per_s,"));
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
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 1);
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
    config.concurrency = Bounds::new(2, 1, 2).unwrap();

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
        Case {
            name: "unsupported scheme",
            endpoint: "ftp://127.0.0.1".into(),
            expected: "URL scheme is not allowed",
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
        Case {
            name: "truncated body",
            endpoint: serve_broken(Broken::TruncatedBody).await,
            expected: "error decoding response body",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 1);
        let mut config = config(source.path(), case.endpoint);
        config.max_attempts = 2;
        config.timeout = Duration::from_millis(200);

        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.name);
    }
}
