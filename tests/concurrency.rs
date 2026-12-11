mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn stays_within_max_concurrency() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 300);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.concurrency = Bounds::new(4, 2, 8).unwrap();
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 300);
    let peak = bucket.peak_in_flight.load(Ordering::SeqCst);
    assert!(
        peak >= 2,
        "peak of {peak} concurrent requests, expected overlap"
    );
    assert!(
        peak <= 8,
        "peak of {peak} concurrent requests, expected at most 8"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cuts_concurrency_on_precondition_failed() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 20);

    let bucket = Arc::new(Bucket {
        fail_once_with: Some(StatusCode::PRECONDITION_FAILED.into()),
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 20);
    assert_eq!(summary.upload.retry_causes.get("412"), Some(&20));
    assert!(summary.upload.limit_decreases > 0);
}
