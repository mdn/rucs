mod common;

use common::*;
use rucs::remove;

/// Below `experiments/1`, except the first, which must survive.
const BELOW: [&str; 6] = [
    "experiments/1/robots.txt",
    "experiments/1/en-us/index.html",
    "experiments/1/en-us/docs/page 0/index.html",
    "experiments/1/en-us/docs/page 1/index.html",
    "experiments/1/de/docs/page 0/index.html",
    "experiments/1/static/app.js",
];
/// Outside `experiments/1`, at and beyond its boundary.
const OUTSIDE: [&str; 4] = [
    "experiments/1",
    "experiments/1-old/index.html",
    "experiments/10/index.html",
    "fred/en-us/index.html",
];

fn all_keys() -> Vec<&'static str> {
    BELOW.iter().chain(&OUTSIDE).copied().collect()
}

fn removing(endpoint: String, targets: &[(&str, &str)]) -> Config {
    let source = Path::new("unused");
    Config {
        targets: targets
            .iter()
            .map(|(bucket, prefix)| target(bucket, prefix, None))
            .collect(),
        ..config(source, endpoint)
    }
}

fn sorted(keys: &[&str]) -> Vec<String> {
    let mut keys: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_every_object_and_folder_below_each_prefix_only() {
    struct Case {
        name: &'static str,
        hierarchical: bool,
        page_size: Option<usize>,
    }
    let cases = [
        Case {
            name: "hierarchical namespace",
            hierarchical: true,
            page_size: None,
        },
        Case {
            name: "hierarchical namespace, paginated",
            hierarchical: true,
            page_size: Some(2),
        },
        Case {
            name: "flat namespace",
            hierarchical: false,
            page_size: None,
        },
    ];
    for case in cases {
        let bucket = |hierarchical: bool| {
            let bucket = if hierarchical {
                Bucket::with_folders(&all_keys())
            } else {
                let bucket = Bucket::default();
                bucket.seed(&all_keys());
                bucket
            };
            Arc::new(Bucket {
                list_page_size: case.page_size,
                ..bucket
            })
        };
        let (one, two) = (bucket(case.hierarchical), bucket(case.hierarchical));
        let endpoint = serve_buckets(&[("one", Arc::clone(&one)), ("two", Arc::clone(&two))]).await;
        let config = removing(
            endpoint,
            &[("one", "experiments/1"), ("two", "experiments/1")],
        );

        let removal = remove(config).await.unwrap();

        let folders = if case.hierarchical { 2 * 9 } else { 0 };
        assert_eq!(removal.objects.found, 12, "{}", case.name);
        assert_eq!(removal.objects.deleted, 12, "{}", case.name);
        assert_eq!(removal.folders.found, folders, "{}", case.name);
        assert_eq!(removal.folders.deleted, folders, "{}", case.name);
        assert_eq!(removal.failed, 0, "{}", case.name);
        for bucket in [&one, &two] {
            assert_eq!(bucket.keys(), sorted(&OUTSIDE), "{}", case.name);
            if case.hierarchical {
                let remaining = [
                    "experiments/",
                    "experiments/1-old/",
                    "experiments/10/",
                    "fred/",
                    "fred/en-us/",
                ];
                assert_eq!(bucket.folder_names(), sorted(&remaining), "{}", case.name);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_large_prefixes_in_few_requests() {
    let keys: Vec<String> = (0..2000)
        .map(|i| {
            format!(
                "experiments/1/{}/docs/page {i}/index.html",
                ["de", "en-us"][i % 2]
            )
        })
        .collect();
    let bucket = Bucket {
        list_page_size: Some(10),
        ..Bucket::default()
    };
    bucket.seed(&keys.iter().map(String::as_str).collect::<Vec<_>>());
    let bucket = Arc::new(bucket);
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = Config {
        dry_run: true,
        ..removing(endpoint, &[("bucket", "experiments/1")])
    };

    let removal = remove(config).await.unwrap();

    assert_eq!(removal.objects.found, 2000);
    // At least one request per page of 10, plus a few to split the spans.
    let lists = bucket.lists.load(Ordering::SeqCst);
    assert!((200..=300).contains(&lists), "{lists} listing requests");
    // Plus the folder listing that the flat bucket rejects.
    assert_eq!(removal.listings, lists as u64 + 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_folders_after_everything_below_them() {
    let bucket = Arc::new(Bucket::with_folders(&all_keys()));
    let endpoint = serve(Arc::clone(&bucket)).await;

    remove(removing(endpoint, &[("bucket", "experiments/1")]))
        .await
        .unwrap();

    let deleted = bucket.deleted_folders.lock().unwrap().clone();
    assert_eq!(deleted.len(), 9, "{deleted:?}");
    assert_eq!(deleted.last().unwrap(), "experiments/1/");
    for (index, folder) in deleted.iter().enumerate() {
        let later_below = deleted[index + 1..]
            .iter()
            .find(|later| later.starts_with(folder.as_str()));
        assert_eq!(later_below, None, "{folder} deleted before {later_below:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_deletes_nothing() {
    let bucket = Arc::new(Bucket::with_folders(&all_keys()));
    let endpoint = serve(Arc::clone(&bucket)).await;
    let config = Config {
        dry_run: true,
        ..removing(endpoint, &[("bucket", "experiments/1")])
    };

    let removal = remove(config).await.unwrap();

    assert!(removal.dry_run);
    assert_eq!(removal.objects.found, 6);
    assert_eq!(removal.folders.found, 9);
    assert_eq!(removal.objects.deleted + removal.folders.deleted, 0);
    assert_eq!(bucket.deletes.load(Ordering::SeqCst), 0);
    assert_eq!(bucket.keys().len(), all_keys().len());
}

#[tokio::test(flavor = "multi_thread")]
async fn keeps_the_folders_of_objects_that_failed_to_delete() {
    let bucket = Arc::new(Bucket {
        undeletable: vec!["experiments/1/en-us/docs/page 1/index.html".to_owned()],
        ..Bucket::with_folders(&all_keys())
    });
    let endpoint = serve(Arc::clone(&bucket)).await;

    let error = remove(removing(endpoint, &[("bucket", "experiments/1")]))
        .await
        .unwrap_err();

    let message = format!("{error:#}");
    assert!(message.contains("1 of 6 deletions failed"), "{message}");
    assert!(
        message.contains("Deleted 5 objects and 0 folders (1 failed)"),
        "{message}"
    );
    let mut remaining = OUTSIDE.to_vec();
    remaining.push("experiments/1/en-us/docs/page 1/index.html");
    assert_eq!(bucket.keys(), sorted(&remaining));
    assert!(bucket.deleted_folders.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_nothing_unless_every_prefix_was_listed() {
    let one = Arc::new(Bucket::with_folders(&all_keys()));
    let two = Arc::new(Bucket {
        reject_lists_with: Some(StatusCode::FORBIDDEN),
        ..Bucket::with_folders(&all_keys())
    });
    let endpoint = serve_buckets(&[("one", Arc::clone(&one)), ("two", Arc::clone(&two))]).await;
    let config = removing(
        endpoint,
        &[("one", "experiments/1"), ("two", "experiments/1")],
    );

    let error = remove(config).await.unwrap_err();

    let message = format!("{error:#}");
    assert!(message.contains("gs://two/experiments/1: "), "{message}");
    assert!(message.contains("nothing was deleted"), "{message}");
    assert_eq!(one.deletes.load(Ordering::SeqCst), 0);
    assert_eq!(one.keys().len(), all_keys().len());
}

fn rm() -> tokio::process::Command {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rucs"));
    command.env_remove("GCS_ACCESS_TOKEN").args(["rm", "-r"]);
    command
}

#[tokio::test(flavor = "multi_thread")]
async fn rm_lists_full_names_in_dry_runs_and_exits_with_the_outcome() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        undeletable: &'static [&'static str],
        code: i32,
        stdout: &'static [&'static str],
        stderr: &'static [&'static str],
        remaining: usize,
    }
    let cases = [
        Case {
            name: "dry run",
            args: &["--dry-run"],
            undeletable: &[],
            code: 0,
            stdout: &[
                "gs://bucket/experiments/1/robots.txt\n",
                "gs://bucket/experiments/1/en-us/docs/page 0/\n",
                "gs://bucket/experiments/1/\n",
                "Would delete 6 objects and 9 folders (dry run)",
            ],
            stderr: &["would delete 6 objects and 9 folders under gs://bucket/experiments/1/"],
            remaining: 10,
        },
        Case {
            name: "deleted",
            args: &[],
            undeletable: &[],
            code: 0,
            stdout: &["Deleted 6 objects and 9 folders (0 failed)"],
            stderr: &["deleting 6 objects and 9 folders under gs://bucket/experiments/1/"],
            remaining: 4,
        },
        Case {
            name: "partly failed",
            args: &[],
            undeletable: &["experiments/1/robots.txt"],
            code: 1,
            stdout: &[],
            stderr: &[
                "error: gs://bucket/experiments/1: 1 of 6 deletions failed",
                "Deleted 5 objects and 0 folders (1 failed)",
            ],
            remaining: 5,
        },
    ];
    for case in cases {
        let bucket = Arc::new(Bucket {
            undeletable: case.undeletable.iter().map(|k| (*k).to_owned()).collect(),
            ..Bucket::with_folders(&all_keys())
        });
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rm()
            .args(["gs://bucket/experiments/1", "--token", "secret"])
            .args(["--endpoint", &endpoint])
            .args(case.args)
            .output()
            .await
            .unwrap();

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(case.code),
            "{}: {stderr}",
            case.name
        );
        for expected in case.stdout {
            assert!(stdout.contains(expected), "{}: {stdout}", case.name);
        }
        for expected in case.stderr {
            assert!(stderr.contains(expected), "{}: {stderr}", case.name);
        }
        assert!(
            !stdout.contains("experiments/1-old"),
            "{}: {stdout}",
            case.name
        );
        assert_eq!(bucket.keys().len(), case.remaining, "{}", case.name);
    }
}
