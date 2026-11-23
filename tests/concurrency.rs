mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn stays_within_max_concurrency() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 300);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.concurrency = Bounds::new(4, 2, 8).unwrap();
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
