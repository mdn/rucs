mod common;

use common::*;

const BUCKETS: [&str; 3] = ["us", "eu", "asia"];
const FILES: usize = 5;

struct Setup {
    source: tempfile::TempDir,
    buckets: Vec<Arc<Bucket>>,
    endpoint: String,
}

async fn setup(buckets: Vec<Bucket>) -> Setup {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), FILES);
    let buckets: Vec<_> = buckets.into_iter().map(Arc::new).collect();
    let named: Vec<_> = BUCKETS
        .iter()
        .copied()
        .zip(buckets.iter().cloned())
        .collect();
    let endpoint = serve_buckets(&named).await;
    Setup {
        source,
        buckets,
        endpoint,
    }
}

impl Setup {
    fn config(&self, unmatched: Option<DeleteUnmatched>) -> Config {
        let mut config = config(self.source.path(), self.endpoint.clone());
        config.targets = BUCKETS[..self.buckets.len()]
            .iter()
            .map(|bucket| target(bucket, "fred", unmatched.clone()))
            .collect();
        config
    }
}

fn uploaded_keys() -> Vec<String> {
    (0..FILES)
        .map(|i| format!("fred/en-us/docs/page {i}/index.html"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_every_file_to_every_target() {
    let setup = setup((0..3).map(|_| Bucket::default()).collect()).await;

    let summary = run(setup.config(None)).await.unwrap();

    assert_eq!(summary.upload.files, (FILES * 3) as u64);
    assert_eq!(summary.targets, 3);
    for (name, bucket) in BUCKETS.iter().zip(&setup.buckets) {
        assert_eq!(bucket.keys(), uploaded_keys(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_to_no_target_when_a_name_is_not_addressable() {
    let setup = setup(vec![Bucket::default(), Bucket::default()]).await;
    let bad = setup.source.path().join("tmp.out");
    std::fs::write(&bad, "bad").unwrap();
    let mut config = setup.config(None);
    config.source = Source::Files(vec![(bad, "a\tb.txt".into())]);

    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("tmp.out"), "{error}");
    for bucket in &setup.buckets {
        assert!(bucket.keys().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn skip_unchanged_compares_each_target_separately() {
    let setup = setup(vec![Bucket::default(), Bucket::default()]).await;
    let mut first = setup.config(None);
    first.targets.truncate(1);
    run(first).await.unwrap();

    let mut config = setup.config(None);
    config.skip_unchanged = true;
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.unchanged, FILES as u64, "skipped in us");
    assert_eq!(summary.upload.files, FILES as u64, "uploaded to eu");
    assert_eq!(setup.buckets[0].puts.load(Ordering::SeqCst), FILES);
    assert_eq!(setup.buckets[1].keys(), uploaded_keys());
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_unmatched_objects_only_after_every_target_received_every_file() {
    struct Case {
        name: &'static str,
        /// Rejects every upload to the second bucket, without aborting the run.
        reject_second: bool,
        /// Whether the stale object remains in the first bucket.
        stale_remains: bool,
    }
    let cases = [
        Case {
            name: "every upload succeeds",
            reject_second: false,
            stale_remains: false,
        },
        Case {
            name: "uploads to one target fail",
            reject_second: true,
            stale_remains: true,
        },
    ];
    for case in cases {
        let second = Bucket {
            reject_all_with: case.reject_second.then_some(StatusCode::BAD_REQUEST),
            ..Bucket::default()
        };
        let setup = setup(vec![Bucket::default(), second]).await;
        for bucket in &setup.buckets {
            bucket.seed(&["fred/old.html"]);
        }

        let result = run(setup.config(Some(DeleteUnmatched::default()))).await;

        assert_eq!(result.is_err(), case.reject_second, "{}", case.name);
        assert_eq!(
            setup.buckets[0]
                .keys()
                .contains(&"fred/old.html".to_owned()),
            case.stale_remains,
            "{}",
            case.name
        );
        assert!(
            setup.buckets[0]
                .keys()
                .iter()
                .all(|key| uploaded_keys().contains(key) || key == "fred/old.html"),
            "{}",
            case.name
        );
        if let Ok(summary) = result {
            let deletion = summary.deletion.unwrap();
            assert_eq!((deletion.found, deletion.deleted), (2, 2), "{}", case.name);
            assert!(setup.buckets[1].keys() == uploaded_keys(), "{}", case.name);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn names_the_target_of_each_failure() {
    let second = Bucket {
        reject_all_with: Some(StatusCode::BAD_REQUEST),
        ..Bucket::default()
    };
    let setup = setup(vec![Bucket::default(), second]).await;

    let error = run(setup.config(None)).await.unwrap_err().to_string();

    assert!(
        error.starts_with(&format!("{FILES} of {} uploads failed", FILES * 2)),
        "{error}"
    );
    assert!(error.contains("gs://eu/fred/en-us/docs/page "), "{error}");
    assert!(!error.contains("gs://us/"), "{error}");
}
