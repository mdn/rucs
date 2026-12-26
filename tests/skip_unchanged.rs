mod common;

use common::*;

fn checking(source: &Path, endpoint: String) -> Config {
    Config {
        skip_unchanged: true,
        ..config(source, endpoint)
    }
}

async fn first_run(source: &Path, bucket: &Arc<Bucket>) -> String {
    let endpoint = serve(Arc::clone(bucket)).await;
    run(config(source, endpoint.clone())).await.unwrap();
    endpoint
}

#[tokio::test(flavor = "multi_thread")]
async fn skips_files_that_are_already_uploaded() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);
    let bucket = Arc::new(Bucket::default());
    let endpoint = first_run(source.path(), &bucket).await;

    let summary = run(checking(source.path(), endpoint)).await.unwrap();

    assert_eq!(summary.upload.files, 0);
    assert_eq!(summary.upload.unchanged, 5);
    assert_eq!(bucket.puts.load(Ordering::SeqCst), 5);
    assert_eq!(bucket.lists.load(Ordering::SeqCst), 1);
    assert!(summary.to_string().contains("unchanged: 5 files"));
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_only_the_changed_file() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);
    let bucket = Arc::new(Bucket::default());
    let endpoint = first_run(source.path(), &bucket).await;
    let changed = "en-us/docs/page 3/index.html";
    std::fs::write(source.path().join(changed), "<p>changed</p>").unwrap();

    let summary = run(checking(source.path(), endpoint)).await.unwrap();

    assert_eq!(summary.upload.files, 1);
    assert_eq!(summary.upload.unchanged, 4);
    assert_eq!(bucket.puts.load(Ordering::SeqCst), 6);
    let objects = bucket.objects.lock().unwrap();
    let mut html = String::new();
    let object = &objects[&format!("deployments/1/{changed}")];
    GzDecoder::new(&object.body[..])
        .read_to_string(&mut html)
        .unwrap();
    assert_eq!(html, "<p>changed</p>");
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_files_whose_metadata_differs() {
    enum Size {
        Stored,
        Different,
        Missing,
    }
    struct Case {
        name: &'static str,
        cache_control: Option<&'static str>,
        compression: Compression,
        /// `Content-Type` of the objects before the second run.
        remote_content_type: &'static str,
        /// Size the listing reports for the objects before the second run.
        remote_size: Size,
    }
    let cases = [
        Case {
            name: "different cache control",
            cache_control: Some("no-store"),
            compression: Compression::Gzip(6),
            remote_content_type: "text/html",
            remote_size: Size::Stored,
        },
        Case {
            name: "cache control removed",
            cache_control: None,
            compression: Compression::Gzip(6),
            remote_content_type: "text/html",
            remote_size: Size::Stored,
        },
        Case {
            name: "different encoding",
            cache_control: Some("public, max-age=3600"),
            compression: Compression::None,
            remote_content_type: "text/html",
            remote_size: Size::Stored,
        },
        Case {
            name: "different content type",
            cache_control: Some("public, max-age=3600"),
            compression: Compression::Gzip(6),
            remote_content_type: "text/plain",
            remote_size: Size::Stored,
        },
        Case {
            name: "different size",
            cache_control: Some("public, max-age=3600"),
            compression: Compression::Gzip(6),
            remote_content_type: "text/html",
            remote_size: Size::Different,
        },
        Case {
            name: "size missing",
            cache_control: Some("public, max-age=3600"),
            compression: Compression::Gzip(6),
            remote_content_type: "text/html",
            remote_size: Size::Missing,
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 2);
        let bucket = Arc::new(Bucket::default());
        let endpoint = first_run(source.path(), &bucket).await;
        for object in bucket.objects.lock().unwrap().values_mut() {
            object.content_type = case.remote_content_type.to_owned();
            match case.remote_size {
                Size::Stored => {}
                Size::Different => object.size = Some((object.body.len() + 1).to_string()),
                Size::Missing => object.size = None,
            }
        }
        let mut config = checking(source.path(), endpoint);
        config.cache_control = case.cache_control.map(str::to_owned);
        config.compression = case.compression;

        let summary = run(config).await.unwrap();

        assert_eq!(summary.upload.files, 2, "{}", case.name);
        assert_eq!(summary.upload.unchanged, 0, "{}", case.name);
        assert_eq!(bucket.puts.load(Ordering::SeqCst), 4, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compares_checksums_without_sending_them() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket::default());
    let endpoint = first_run(source.path(), &bucket).await;
    let changed = "en-us/docs/page 1/index.html";
    std::fs::write(source.path().join(changed), "<p>changed</p>").unwrap();
    let mut config = checking(source.path(), endpoint);
    config.crc32c = false;

    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 1);
    assert_eq!(summary.upload.unchanged, 2);
    let objects = bucket.objects.lock().unwrap();
    assert_eq!(objects[&format!("deployments/1/{changed}")].hash, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn skips_files_in_a_whole_bucket() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&["unrelated.txt"]);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let mut config = checking(source.path(), endpoint);
    config.targets[0].prefix = String::new();

    let first = run(config.clone()).await.unwrap();
    let second = run(config).await.unwrap();

    assert_eq!((first.upload.files, first.upload.unchanged), (3, 0));
    assert_eq!((second.upload.files, second.upload.unchanged), (0, 3));
    assert_eq!(bucket.puts.load(Ordering::SeqCst), 3);
    assert_eq!(bucket.lists.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_everything_when_listing_fails() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket {
        reject_lists_with: Some(StatusCode::FORBIDDEN),
        ..Default::default()
    });
    let endpoint = serve(Arc::clone(&bucket)).await;

    let summary = run(checking(source.path(), endpoint)).await.unwrap();

    assert_eq!(summary.upload.files, 3);
    assert_eq!(summary.upload.unchanged, 0);
    assert_eq!(bucket.keys().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_after_uploading_when_listing_for_deletion_fails() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket {
        reject_lists_with: Some(StatusCode::FORBIDDEN),
        ..Default::default()
    });
    let endpoint = serve(Arc::clone(&bucket)).await;
    let mut config = checking(source.path(), endpoint);
    config.targets[0].delete_unmatched = Some(DeleteUnmatched::default());

    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(
        error.contains("cannot list objects: 403 Forbidden"),
        "{error}"
    );
    assert!(error.contains("Uploaded 3 files"), "{error}");
    assert_eq!(bucket.keys().len(), 3);
    assert_eq!(bucket.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_once_when_also_deleting_unmatched_objects() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket::default());
    let endpoint = first_run(source.path(), &bucket).await;
    bucket.seed(&["deployments/1/old.txt", "deployments/1/static/old.js"]);
    let mut config = checking(source.path(), endpoint);
    config.targets[0].delete_unmatched = Some(DeleteUnmatched::default());

    let summary = run(config).await.unwrap();

    assert_eq!(bucket.lists.load(Ordering::SeqCst), 1);
    assert_eq!(summary.upload.files, 0);
    assert_eq!(summary.upload.unchanged, 3);
    let deletion = Deletion {
        found: 2,
        deleted: 2,
        changed: 0,
    };
    assert_eq!(summary.deletion, Some(deletion));
    assert_eq!(bucket.puts.load(Ordering::SeqCst), 3);
    assert_eq!(bucket.keys().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_reports_what_would_be_uploaded_without_sending() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);
    let bucket = Arc::new(Bucket::default());
    let endpoint = first_run(source.path(), &bucket).await;
    std::fs::write(
        source.path().join("en-us/docs/page 2/index.html"),
        "<p>changed</p>",
    )
    .unwrap();
    std::fs::write(source.path().join("new.txt"), "new").unwrap();
    let mut config = checking(source.path(), endpoint);
    config.dry_run = true;

    let summary = run(config).await.unwrap();

    assert!(summary.dry_run);
    assert_eq!(summary.upload.files, 2);
    assert_eq!(summary.upload.unchanged, 4);
    assert_eq!(bucket.puts.load(Ordering::SeqCst), 5);
    let text = summary.to_string();
    assert!(text.contains("Would upload 2 files (dry run)"), "{text}");
    assert!(
        text.contains("unchanged: 4 files already in the destination"),
        "{text}"
    );
}
