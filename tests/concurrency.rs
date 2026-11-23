mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn stays_within_concurrency() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 300);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.concurrency = 8;
    let uploaded = run(config).await.unwrap();

    assert_eq!(uploaded, 300);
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
