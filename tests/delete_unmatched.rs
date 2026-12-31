mod common;

use common::*;

fn deleting(source: &Path, endpoint: String, unmatched: DeleteUnmatched) -> Config {
    let mut config = config(source, endpoint);
    config.targets[0].delete_unmatched = Some(unmatched);
    config
}

const STALE: [&str; 5] = [
    "deployments/1/old/index.html",
    "deployments/1/static/old.js",
    "deployments/1/static-other/x.js",
    "deployments/1/en-us/docs/page 0/index.html",
    "deployments/10/unrelated.txt",
];

/// `STALE` after uploading one page, sorted.
const STALE_AND_UPLOADED: [&str; 5] = [
    "deployments/1/en-us/docs/page 0/index.html",
    "deployments/1/old/index.html",
    "deployments/1/static-other/x.js",
    "deployments/1/static/old.js",
    "deployments/10/unrelated.txt",
];

fn unmatched_options(keep: &[&str]) -> DeleteUnmatched {
    DeleteUnmatched {
        keep: keep
            .iter()
            .map(|kept| Prefix::new(*kept).unwrap())
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_unmatched_objects_except_kept_prefixes() {
    struct Case {
        name: &'static str,
        unmatched: DeleteUnmatched,
        remaining: Vec<&'static str>,
        deletion: Deletion,
    }
    let cases = [
        Case {
            name: "keep static",
            unmatched: unmatched_options(&["static"]),
            remaining: vec![
                "deployments/1/en-us/docs/page 0/index.html",
                "deployments/1/en-us/docs/page 1/index.html",
                "deployments/1/en-us/docs/page 2/index.html",
                "deployments/1/static/old.js",
                "deployments/10/unrelated.txt",
            ],
            deletion: Deletion {
                found: 2,
                deleted: 2,
                ..Deletion::default()
            },
        },
        Case {
            name: "keep two prefixes",
            unmatched: unmatched_options(&["static", "old"]),
            remaining: vec![
                "deployments/1/en-us/docs/page 0/index.html",
                "deployments/1/en-us/docs/page 1/index.html",
                "deployments/1/en-us/docs/page 2/index.html",
                "deployments/1/old/index.html",
                "deployments/1/static/old.js",
                "deployments/10/unrelated.txt",
            ],
            deletion: Deletion {
                found: 1,
                deleted: 1,
                ..Deletion::default()
            },
        },
        Case {
            name: "nothing kept",
            unmatched: unmatched_options(&[]),
            remaining: vec![
                "deployments/1/en-us/docs/page 0/index.html",
                "deployments/1/en-us/docs/page 1/index.html",
                "deployments/1/en-us/docs/page 2/index.html",
                "deployments/10/unrelated.txt",
            ],
            deletion: Deletion {
                found: 3,
                deleted: 3,
                ..Deletion::default()
            },
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 3);
        let bucket = Arc::new(Bucket {
            // Smaller than the listing, to walk several pages.
            list_page_size: Some(2),
            ..Default::default()
        });
        bucket.seed(&STALE);
        let endpoint = serve(Arc::clone(&bucket)).await;
        let config = deleting(source.path(), endpoint, case.unmatched);

        let summary = run(config).await.unwrap();

        assert_eq!(summary.deletion, Some(case.deletion), "{}", case.name);
        assert_eq!(bucket.keys(), case.remaining, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_from_the_whole_bucket_without_a_prefix() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 1);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&STALE);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let mut config = deleting(source.path(), endpoint, unmatched_options(&[]));
    config.targets[0].prefix = String::new();

    let summary = run(config).await.unwrap();

    assert_eq!(
        summary.deletion,
        Some(Deletion {
            found: 5,
            deleted: 5,
            changed: 0,
        })
    );
    assert_eq!(bucket.keys(), ["en-us/docs/page 0/index.html"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_the_destination_in_ranges() {
    let source = tempfile::tempdir().unwrap();
    // Enough keys for three ranges.
    write_files(source.path(), 1700);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&[
        "deployments/1/a-first.txt",
        "deployments/1/en-us/docs/page 500/old.html",
        "deployments/1/z-last.txt",
        "deployments/10/unrelated.txt",
    ]);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = deleting(source.path(), endpoint, unmatched_options(&[]));

    let summary = run(config).await.unwrap();

    let deletion = Deletion {
        found: 3,
        deleted: 3,
        changed: 0,
    };
    assert_eq!(summary.deletion, Some(deletion));
    assert_eq!(bucket.lists.load(Ordering::SeqCst), 3);
    assert_eq!(bucket.keys().len(), 1701);
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_uploads_and_deletes_nothing() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&STALE);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let mut config = deleting(source.path(), endpoint, unmatched_options(&["static"]));
    config.dry_run = true;

    let summary = run(config).await.unwrap();

    assert!(summary.dry_run);
    assert_eq!(summary.upload.files, 3);
    let deletion = Deletion {
        found: 2,
        ..Deletion::default()
    };
    assert_eq!(summary.deletion, Some(deletion));
    let mut untouched = STALE.to_vec();
    untouched.sort_unstable();
    assert_eq!(bucket.keys(), untouched);
}

#[tokio::test(flavor = "multi_thread")]
async fn leaves_objects_replaced_after_listing() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 1);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&STALE);
    *bucket.replace_after_list.lock().unwrap() = vec!["deployments/1/old/index.html".into()];
    *bucket.remove_after_list.lock().unwrap() = vec!["deployments/1/static/old.js".into()];
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = deleting(source.path(), endpoint, unmatched_options(&[]));

    let summary = run(config).await.unwrap();

    // The replaced object survives, and an object that is already gone counts as deleted.
    assert_eq!(
        summary.deletion,
        Some(Deletion {
            found: 3,
            deleted: 2,
            changed: 1,
        })
    );
    assert_eq!(
        bucket.keys(),
        [
            "deployments/1/en-us/docs/page 0/index.html",
            "deployments/1/old/index.html",
            "deployments/10/unrelated.txt",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn leaves_objects_whose_names_are_not_addressable() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 1);
    let bucket = Arc::new(Bucket::default());
    bucket.seed(&[
        "deployments/1/./x.txt",
        "deployments/1/old.txt",
        "deployments/1/old/../index.html",
        "deployments/1/tab\t.txt",
    ]);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = deleting(source.path(), endpoint, unmatched_options(&[]));

    let summary = run(config).await.unwrap();

    assert_eq!(
        summary.deletion,
        Some(Deletion {
            found: 1,
            deleted: 1,
            changed: 0,
        })
    );
    assert_eq!(bucket.deletes.load(Ordering::SeqCst), 1);
    assert_eq!(
        bucket.keys(),
        [
            "deployments/1/./x.txt",
            "deployments/1/en-us/docs/page 0/index.html",
            "deployments/1/old/../index.html",
            "deployments/1/tab\t.txt",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_nothing_when_an_upload_fails() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    // A 400 fails the upload without aborting the run, unlike a 403.
    let bucket = Arc::new(Bucket {
        first_answers: Mutex::new(VecDeque::from([StatusCode::BAD_REQUEST.into()])),
        ..Default::default()
    });
    bucket.seed(&STALE);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = deleting(source.path(), endpoint, unmatched_options(&[]));

    run(config).await.unwrap_err();

    let keys = bucket.keys();
    for key in STALE {
        assert!(keys.iter().any(|kept| kept == key), "{key} was deleted");
    }
    assert_eq!(bucket.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_when_listing_or_deleting_fails() {
    struct Case {
        name: &'static str,
        bucket: Bucket,
        expected: &'static str,
        /// `None` when the run is aborted, which leaves some deletions unsent.
        delete_requests: Option<usize>,
    }
    let cases = [
        Case {
            name: "listing forbidden",
            bucket: Bucket {
                reject_lists_with: Some(StatusCode::FORBIDDEN),
                ..Default::default()
            },
            expected: "cannot list objects: 403 Forbidden",
            delete_requests: Some(0),
        },
        Case {
            name: "listing unavailable",
            bucket: Bucket {
                reject_lists_with: Some(StatusCode::SERVICE_UNAVAILABLE),
                ..Default::default()
            },
            expected: "cannot list objects: gave up after 3 attempts: 503 Service Unavailable",
            delete_requests: Some(0),
        },
        Case {
            name: "deleting forbidden",
            bucket: Bucket {
                reject_deletes_with: Some(StatusCode::FORBIDDEN),
                ..Default::default()
            },
            expected: "of 3 deletions failed",
            delete_requests: None,
        },
        Case {
            name: "deleting unavailable",
            bucket: Bucket {
                reject_deletes_with: Some(StatusCode::SERVICE_UNAVAILABLE),
                ..Default::default()
            },
            expected: "3 of 3 deletions failed",
            delete_requests: Some(9),
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 1);
        let bucket = Arc::new(case.bucket);
        bucket.seed(&STALE);
        let endpoint = serve(Arc::clone(&bucket)).await;
        let mut config = deleting(source.path(), endpoint, unmatched_options(&[]));
        config.max_attempts = 3;

        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.name);
        assert!(error.contains("Uploaded 1 files"), "{}: {error}", case.name);
        assert_eq!(bucket.keys(), STALE_AND_UPLOADED, "{}", case.name);
        if let Some(delete_requests) = case.delete_requests {
            let actual = bucket.deletes.load(Ordering::SeqCst);
            assert_eq!(actual, delete_requests, "{}", case.name);
        }
    }
}
