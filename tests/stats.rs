mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn fails_before_uploading_when_stats_file_cannot_be_created() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.stats_file = Some(source.path().join("missing/stats.jsonl"));
    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("cannot create stats file"), "{error}");
    assert!(bucket.objects.lock().unwrap().is_empty());
}
