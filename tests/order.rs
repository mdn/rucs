mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn uploads_every_file_in_every_order() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 50);
    for i in 0..50 {
        let dir = source.path().join(format!("en-us/docs/page {i}"));
        std::fs::write(dir.join("metadata.json"), "{}").unwrap();
    }
    let mut expected = Vec::new();
    for i in 0..50 {
        for name in ["index.html", "metadata.json"] {
            expected.push(format!("deployments/1/en-us/docs/page {i}/{name}"));
        }
    }
    expected.sort();

    for order in [Order::Random, Order::Seed, Order::LargeSeed, Order::Spread] {
        let bucket = Arc::new(Bucket::default());
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.order = order;
        let summary = run(config).await.unwrap();
        assert_eq!(
            (summary.upload.files, summary.upload.failed),
            (100, 0),
            "{order:?}"
        );
        assert_eq!(bucket.keys(), expected, "{order:?}");
    }
}
