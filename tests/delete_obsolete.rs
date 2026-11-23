mod common;

use common::*;

fn deleting(source: &Path, endpoint: String, obsolete: Obsolete) -> Config {
    let mut config = config(source, endpoint);
    if let Scope::Prefix {
        delete_obsolete, ..
    } = &mut config.scope
    {
        *delete_obsolete = Some(obsolete);
    }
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

fn obsolete(keep: &[&str], dry_run: bool) -> Obsolete {
    Obsolete {
        keep: keep.iter().map(|kept| (*kept).to_owned()).collect(),
        dry_run,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_obsolete_objects_except_kept_prefixes() {
    struct Case {
        name: &'static str,
        obsolete: Obsolete,
        remaining: Vec<&'static str>,
        deletion: Deletion,
    }
    let cases = [
        Case {
            name: "keep static",
            obsolete: obsolete(&["static/"], false),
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
            name: "keep static without trailing slash",
            obsolete: obsolete(&["static"], false),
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
            name: "nothing kept",
            obsolete: obsolete(&[], false),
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
        Case {
            name: "dry run",
            obsolete: obsolete(&["static/"], true),
            remaining: vec![
                "deployments/1/en-us/docs/page 0/index.html",
                "deployments/1/en-us/docs/page 1/index.html",
                "deployments/1/en-us/docs/page 2/index.html",
                "deployments/1/old/index.html",
                "deployments/1/static-other/x.js",
                "deployments/1/static/old.js",
                "deployments/10/unrelated.txt",
            ],
            deletion: Deletion {
                found: 2,
                dry_run: true,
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
        let config = deleting(source.path(), endpoint, case.obsolete);

        let summary = run(config).await.unwrap();

        assert_eq!(summary.deletion, Some(case.deletion), "{}", case.name);
        assert_eq!(bucket.keys(), case.remaining, "{}", case.name);
    }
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
    let config = deleting(source.path(), endpoint, obsolete(&[], false));

    let summary = run(config).await.unwrap();

    // The replaced object survives, and an object that is already gone counts as deleted.
    assert_eq!(
        summary.deletion,
        Some(Deletion {
            found: 3,
            deleted: 2,
            changed: 1,
            dry_run: false,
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
async fn deletes_nothing_when_an_upload_fails() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);
    // A 400 fails each upload without aborting the run, unlike a 403.
    let bucket = Arc::new(Bucket {
        reject_all_with: Some(StatusCode::BAD_REQUEST),
        ..Default::default()
    });
    bucket.seed(&STALE);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = deleting(source.path(), endpoint, obsolete(&[], false));

    run(config).await.unwrap_err();

    assert_eq!(bucket.keys().len(), STALE.len());
    assert_eq!(bucket.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_when_listing_or_deleting_fails() {
    struct Case {
        name: &'static str,
        bucket: Bucket,
        expected: &'static str,
        /// `None` when the run is aborted, which leaves some deletions unsent.
        deletes: Option<usize>,
    }
    let cases = [
        Case {
            name: "listing forbidden",
            bucket: Bucket {
                reject_lists_with: Some(StatusCode::FORBIDDEN),
                ..Default::default()
            },
            expected: "cannot list objects: 403 Forbidden",
            deletes: Some(0),
        },
        Case {
            name: "listing unavailable",
            bucket: Bucket {
                reject_lists_with: Some(StatusCode::SERVICE_UNAVAILABLE),
                ..Default::default()
            },
            expected: "cannot list objects: gave up after 3 attempts: 503 Service Unavailable",
            deletes: Some(0),
        },
        Case {
            name: "deleting forbidden",
            bucket: Bucket {
                reject_deletes_with: Some(StatusCode::FORBIDDEN),
                ..Default::default()
            },
            expected: "of 3 deletions failed",
            deletes: None,
        },
        Case {
            name: "deleting unavailable",
            bucket: Bucket {
                reject_deletes_with: Some(StatusCode::SERVICE_UNAVAILABLE),
                ..Default::default()
            },
            expected: "3 of 3 deletions failed",
            deletes: Some(9),
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 1);
        let bucket = Arc::new(case.bucket);
        bucket.seed(&STALE);
        let endpoint = serve(Arc::clone(&bucket)).await;
        let mut config = deleting(source.path(), endpoint, obsolete(&[], false));
        config.max_attempts = 3;

        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.name);
        assert_eq!(bucket.keys(), STALE_AND_UPLOADED, "{}", case.name);
        if let Some(deletes) = case.deletes {
            let actual = bucket.deletes.load(Ordering::SeqCst);
            assert_eq!(actual, deletes, "{}", case.name);
        }
    }
}
