use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::process::Output;
use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use tokio::process::Command;

mod common;
use common::{Bucket, serve};

/// Map each object name to the `Authorization` header received for it.
fn authorizations(bucket: &Bucket) -> BTreeMap<String, Option<String>> {
    let objects = bucket.objects.lock().unwrap();
    objects
        .iter()
        .map(|(name, object)| (name.clone(), object.authorization.clone()))
        .collect()
}

fn rucs() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rucs"));
    command.env_remove("GCS_ACCESS_TOKEN");
    command
}

fn rsync() -> Command {
    let mut command = rucs();
    command.args(["rsync", "-r"]);
    command
}

fn write_source(root: &Path) {
    std::fs::create_dir_all(root.join("docs")).unwrap();
    std::fs::write(root.join("robots.txt"), "User-agent: *").unwrap();
    std::fs::write(root.join("docs/index.html"), "<p>docs</p>").unwrap();
}

fn text(output: &Output) -> (Option<i32>, String, String) {
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_with_the_given_token_and_exits_0() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket::default());
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1/", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .output()
        .await
        .unwrap();

    let (code, stdout, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    let first = stdout
        .lines()
        .find(|l| l.starts_with("Uploaded "))
        .unwrap_or("");
    assert!(first.starts_with("Uploaded 2 files in "), "{stdout}");
    let expected = ["deployments/1/docs/index.html", "deployments/1/robots.txt"]
        .map(|key| (key.to_owned(), Some("Bearer secret".to_owned())));
    assert_eq!(authorizations(&bucket), BTreeMap::from(expected));
}

#[tokio::test(flavor = "multi_thread")]
async fn exits_1_when_an_upload_is_rejected() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket {
        first_answers: Mutex::new(VecDeque::from([StatusCode::FORBIDDEN.into()])),
        ..Default::default()
    });
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .output()
        .await
        .unwrap();

    let (code, _, stderr) = text(&output);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("error: "), "{stderr}");
    assert!(stderr.contains("403 Forbidden"), "{stderr}");
    assert!(stderr.contains("of 2 uploads failed"), "{stderr}");
    assert!(bucket.objects.lock().unwrap().len() <= 1, "{stderr}");
    assert!(!stderr.contains("secret"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_unmatched_objects_unless_kept_or_dry_run() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        stderr: &'static str,
        stdout: &'static str,
        remaining: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "delete",
            args: &[
                "--delete-unmatched-destination-objects",
                "--keep-unmatched",
                "static/",
            ],
            stderr: "deleting 1 unmatched objects under deployments/1/",
            stdout: "unmatched: 1 found",
            remaining: &[
                "deployments/1/docs/index.html",
                "deployments/1/robots.txt",
                "deployments/1/static/kept.js",
            ],
        },
        Case {
            name: "dry run",
            args: &["--delete-unmatched-destination-objects", "--dry-run"],
            stderr: "would delete 2 unmatched objects under deployments/1/",
            stdout: "none deleted (dry run)",
            remaining: &["deployments/1/old.txt", "deployments/1/static/kept.js"],
        },
        Case {
            name: "dry run without deletion",
            args: &["--dry-run"],
            stderr: "",
            stdout: "Would upload 2 files (dry run)",
            remaining: &["deployments/1/old.txt", "deployments/1/static/kept.js"],
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        bucket.seed(&["deployments/1/old.txt", "deployments/1/static/kept.js"]);
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rsync()
            .arg(source.path())
            .args(["gs://bucket/deployments/1", "--token", "secret"])
            .args(["--endpoint", &endpoint])
            .args(case.args)
            .output()
            .await
            .unwrap();

        let (code, stdout, stderr) = text(&output);
        assert_eq!(code, Some(0), "{}: {stderr}", case.name);
        assert!(stderr.contains(case.stderr), "{}: {stderr}", case.name);
        assert!(stdout.contains(case.stdout), "{}: {stdout}", case.name);
        assert_eq!(bucket.keys(), case.remaining, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cp_names_objects_after_the_destination_or_the_files() {
    struct Case {
        name: &'static str,
        sources: &'static [&'static str],
        destinations: &'static [&'static str],
        expected: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "object name",
            sources: &["robots.txt"],
            destinations: &["gs://bucket/deployments/1/crawlers.txt"],
            expected: &["deployments/1/crawlers.txt"],
        },
        Case {
            name: "object name at the bucket root",
            sources: &["robots.txt"],
            destinations: &["gs://bucket/crawlers.txt"],
            expected: &["crawlers.txt"],
        },
        Case {
            name: "prefix",
            sources: &["robots.txt", "docs/index.html"],
            destinations: &["gs://bucket/deployments/1/"],
            expected: &["deployments/1/index.html", "deployments/1/robots.txt"],
        },
        Case {
            name: "several destinations",
            sources: &["robots.txt", "docs/index.html"],
            destinations: &["gs://bucket/a/", "gs://bucket/b/"],
            expected: &[
                "a/index.html",
                "a/robots.txt",
                "b/index.html",
                "b/robots.txt",
            ],
        },
        Case {
            name: "bucket",
            sources: &["robots.txt"],
            destinations: &["gs://bucket"],
            expected: &["robots.txt"],
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rucs()
            .arg("cp")
            .args(case.sources.iter().map(|file| source.path().join(file)))
            .args(case.destinations)
            .args(["--token", "secret"])
            .args(["--endpoint", &endpoint])
            .output()
            .await
            .unwrap();

        let (code, _, stderr) = text(&output);
        assert_eq!(code, Some(0), "{}: {stderr}", case.name);
        assert_eq!(bucket.keys(), case.expected, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cp_rejects_directories_and_missing_files() {
    struct Case {
        name: &'static str,
        source: &'static str,
        stderr: &'static str,
    }
    let cases = [
        Case {
            name: "directory",
            source: "docs",
            stderr: "is a directory; use `rucs rsync -r`",
        },
        Case {
            name: "missing file",
            source: "missing.txt",
            stderr: "cannot read",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rucs()
            .arg("cp")
            .arg(source.path().join(case.source))
            .args(["gs://bucket/deployments/1/", "--token", "secret"])
            .args(["--endpoint", &endpoint])
            .output()
            .await
            .unwrap();

        let (code, _, stderr) = text(&output);
        assert_eq!(code, Some(1), "{}: {stderr}", case.name);
        assert!(stderr.contains(case.stderr), "{}: {stderr}", case.name);
        assert!(bucket.objects.lock().unwrap().is_empty(), "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exits_1_when_the_source_has_no_files() {
    let source = tempfile::tempdir().unwrap();
    std::fs::create_dir(source.path().join("empty")).unwrap();
    let bucket = Arc::new(Bucket::default());
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .output()
        .await
        .unwrap();

    let (code, _, stderr) = text(&output);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("no files found in"), "{stderr}");
    assert!(bucket.objects.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_unmatched_objects_in_full_only_in_dry_runs() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        stdout: &'static [&'static str],
        stderr: &'static [&'static str],
        absent: &'static str,
    }
    let cases = [
        Case {
            name: "dry run",
            args: &["--dry-run"],
            stdout: &["deployments/1/old-00.txt\n", "deployments/1/old-21.txt\n"],
            stderr: &["would delete 22 unmatched objects"],
            absent: "more",
        },
        Case {
            name: "delete",
            args: &[],
            stdout: &[],
            stderr: &["  deployments/1/old-19.txt\n", "  ... and 2 more\n"],
            absent: "old-20.txt",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        for i in 0..22 {
            bucket.seed(&[&format!("deployments/1/old-{i:02}.txt")]);
        }
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rsync()
            .arg(source.path())
            .args(["gs://bucket/deployments/1", "--token", "secret"])
            .args(["--endpoint", &endpoint])
            .arg("--delete-unmatched-destination-objects")
            .args(case.args)
            .output()
            .await
            .unwrap();

        let (code, stdout, stderr) = text(&output);
        assert_eq!(code, Some(0), "{}: {stderr}", case.name);
        for expected in case.stdout {
            assert!(stdout.contains(expected), "{}: {stdout}", case.name);
        }
        for expected in case.stderr {
            assert!(stderr.contains(expected), "{}: {stderr}", case.name);
        }
        assert!(!stderr.contains(case.absent), "{}: {stderr}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_to_several_destinations_and_names_their_unmatched_objects() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        stdout: &'static [&'static str],
        remaining: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "dry run",
            args: &["--dry-run"],
            stdout: &[
                "gs://bucket/a/old.txt\n",
                "gs://bucket/b/old.txt\n",
                "Would upload 4 files to 2 destinations (dry run)",
            ],
            remaining: &["a/old.txt", "b/old.txt"],
        },
        Case {
            name: "delete",
            args: &[],
            stdout: &["Uploaded 4 files to 2 destinations in"],
            remaining: &[
                "a/docs/index.html",
                "a/robots.txt",
                "b/docs/index.html",
                "b/robots.txt",
            ],
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        bucket.seed(&["a/old.txt", "b/old.txt"]);
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rsync()
            .arg(source.path())
            .args(["gs://bucket/a", "gs://bucket/b", "--token", "secret"])
            .args(["--endpoint", &endpoint])
            .arg("--delete-unmatched-destination-objects")
            .args(case.args)
            .output()
            .await
            .unwrap();

        let (code, stdout, stderr) = text(&output);
        assert_eq!(code, Some(0), "{}: {stderr}", case.name);
        for expected in case.stdout {
            assert!(stdout.contains(expected), "{}: {stdout}", case.name);
        }
        assert_eq!(bucket.keys(), case.remaining, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn counts_unmatched_objects_once_when_ranges_overlap() {
    let source = tempfile::tempdir().unwrap();
    // Enough files for two ranges, which this bucket answers alike.
    for i in 0..801 {
        std::fs::write(source.path().join(format!("{i}.txt")), "x").unwrap();
    }
    let bucket = Arc::new(Bucket {
        ignore_list_offsets: true,
        ..Default::default()
    });
    bucket.seed(&["deployments/1/old.txt"]);
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .args(["--delete-unmatched-destination-objects", "--dry-run"])
        .output()
        .await
        .unwrap();

    let (code, _, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(
        stderr.contains("would delete 1 unmatched objects"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn warns_about_objects_replaced_since_listing() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket {
        reject_deletes_with: Some(StatusCode::PRECONDITION_FAILED),
        ..Default::default()
    });
    bucket.seed(&["deployments/1/old.txt"]);
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .arg("--delete-unmatched-destination-objects")
        .output()
        .await
        .unwrap();

    let (code, stdout, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    let warning = "warning: not deleted deployments/1/old.txt: replaced since listing\n";
    assert!(stderr.contains(warning), "{stderr}");
    assert!(stdout.contains("1 replaced since listing"), "{stdout}");
}

#[tokio::test(flavor = "multi_thread")]
async fn warns_and_uploads_everything_when_listing_for_checksums_fails() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket {
        reject_lists_with: Some(StatusCode::FORBIDDEN),
        ..Default::default()
    });
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rsync()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .arg("--skip-unchanged")
        .output()
        .await
        .unwrap();

    let (code, stdout, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    let warning =
        "warning: listing failed, uploading every file: listing failed for 1 of 1 ranges:";
    assert!(stderr.contains(warning), "{stderr}");
    assert!(
        stderr.contains("cannot list objects: 403 Forbidden"),
        "{stderr}"
    );
    assert!(stdout.contains("Uploaded 2 files in"), "{stdout}");
    assert_eq!(bucket.objects.lock().unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn rejects_invalid_arguments_before_uploading() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        code: i32,
        stderr: &'static str,
    }
    let cases = [
        Case {
            name: "missing subcommand",
            args: &[],
            code: 2,
            stderr: "Usage:",
        },
        Case {
            name: "missing arguments",
            args: &["rsync", "-r"],
            code: 2,
            stderr: "Usage:",
        },
        Case {
            name: "non-recursive upload",
            args: &["rsync", "dir", "gs://bucket", "--token", "secret"],
            code: 2,
            stderr: "--recursive",
        },
        Case {
            name: "unsupported option",
            args: &["rsync", "-r", "dir", "gs://bucket", "--no-clobber"],
            code: 2,
            stderr: "unexpected argument '--no-clobber'",
        },
        Case {
            name: "destination without scheme",
            args: &["rsync", "-r", "dir", "bucket/prefix", "--token", "secret"],
            code: 1,
            stderr: "destination must start with gs://",
        },
        Case {
            name: "destination with leading empty segment",
            args: &["rsync", "-r", "dir", "gs://bucket//a", "--token", "secret"],
            code: 1,
            stderr: "prefix must not contain empty",
        },
        Case {
            name: "destination with doubled slash",
            args: &[
                "rsync",
                "-r",
                "dir",
                "gs://bucket/a//b",
                "--token",
                "secret",
            ],
            code: 1,
            stderr: "prefix must not contain empty",
        },
        Case {
            name: "download",
            args: &[
                "rsync",
                "-r",
                "gs://bucket/prefix",
                "dir",
                "--token",
                "secret",
            ],
            code: 1,
            stderr: "source must be a local directory",
        },
        Case {
            name: "overlapping destinations",
            args: &[
                "rsync",
                "-r",
                "dir",
                "gs://bucket/fred",
                "gs://bucket/fred/static",
                "--token",
                "secret",
            ],
            code: 1,
            stderr: "destinations gs://bucket/fred and gs://bucket/fred/static overlap",
        },
        Case {
            name: "copy between buckets",
            args: &["rsync", "-r", "gs://a", "gs://b", "--token", "secret"],
            code: 1,
            stderr: "source must be a local directory",
        },
        Case {
            name: "recursive copy",
            args: &["cp", "-r", "dir", "gs://bucket/", "--token", "secret"],
            code: 1,
            stderr: "cp does not upload directories; use `rucs rsync -r`",
        },
        Case {
            name: "checksums on cp",
            args: &[
                "cp",
                "a",
                "gs://bucket/",
                "--skip-unchanged",
                "--token",
                "secret",
            ],
            code: 2,
            stderr: "unexpected argument '--skip-unchanged'",
        },
        Case {
            name: "several files as one object",
            args: &["cp", "a", "b", "gs://bucket/object", "--token", "secret"],
            code: 1,
            stderr: "destination must end with / to copy several files",
        },
        Case {
            name: "files with the same name",
            args: &["cp", "a/x", "b/x", "gs://bucket/", "--token", "secret"],
            code: 1,
            stderr: "several sources would be uploaded as x",
        },
        Case {
            name: "copy from a bucket",
            args: &["cp", "gs://a/object", "gs://b/", "--token", "secret"],
            code: 1,
            stderr: "sources must be local files",
        },
        Case {
            name: "copy without destination",
            args: &["cp", "file"],
            code: 2,
            stderr: "Usage:",
        },
        Case {
            name: "destination with parent segment",
            args: &[
                "rsync",
                "-r",
                "dir",
                "gs://bucket/a/../b",
                "--token",
                "secret",
            ],
            code: 1,
            stderr: "invalid destination: prefix must not contain",
        },
        Case {
            name: "inverted concurrency bounds",
            args: &[
                "rsync",
                "-r",
                "dir",
                "gs://bucket",
                "--token",
                "secret",
                "--min-concurrency",
                "9",
                "--max-concurrency",
                "8",
            ],
            code: 1,
            stderr: "--min-concurrency (9) must not exceed --max-concurrency (8)",
        },
        Case {
            name: "non-recursive rm",
            args: &["rm", "gs://bucket/a", "--token", "secret"],
            code: 2,
            stderr: "--recursive",
        },
        Case {
            name: "rm without prefix",
            args: &["rm", "-r", "--token", "secret"],
            code: 2,
            stderr: "Usage:",
        },
        Case {
            name: "rm of a whole bucket",
            args: &["rm", "-r", "gs://bucket/", "--token", "secret"],
            code: 1,
            stderr: "rm needs a prefix, not a whole bucket: gs://bucket/",
        },
        Case {
            name: "rm of overlapping prefixes",
            args: &[
                "rm",
                "-r",
                "gs://bucket/a",
                "gs://bucket/a/b",
                "--token",
                "x",
            ],
            code: 1,
            stderr: "destinations gs://bucket/a and gs://bucket/a/b overlap",
        },
        Case {
            name: "upload options on rm",
            args: &["rm", "-r", "gs://bucket/a", "--gzip-level", "6"],
            code: 2,
            stderr: "unexpected argument '--gzip-level'",
        },
    ];
    for case in cases {
        let output = rucs().args(case.args).output().await.unwrap();
        let (code, _, stderr) = text(&output);
        assert_eq!(code, Some(case.code), "{}: {stderr}", case.name);
        assert!(stderr.contains(case.stderr), "{}: {stderr}", case.name);
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn falls_back_to_gcloud_for_the_default_endpoint() {
    struct Case {
        name: &'static str,
        /// An empty value counts as no token.
        token: Option<&'static str>,
        gcloud: (&'static str, &'static str),
        code: i32,
        expected: &'static str,
    }
    let cases = [
        Case {
            name: "no token",
            token: None,
            gcloud: ("FAKE_GCLOUD_TOKEN", "from-gcloud"),
            code: 0,
            expected: "Would upload 2 files",
        },
        Case {
            name: "empty token",
            token: Some(""),
            gcloud: ("FAKE_GCLOUD_TOKEN", "from-gcloud"),
            code: 0,
            expected: "Would upload 2 files",
        },
        Case {
            name: "token from the environment",
            token: Some("from-env"),
            gcloud: ("FAKE_GCLOUD_ERROR", "must not be called"),
            code: 0,
            expected: "Would upload 2 files",
        },
        Case {
            name: "gcloud fails",
            token: None,
            gcloud: ("FAKE_GCLOUD_ERROR", "not logged in"),
            code: 1,
            expected: "gcloud auth print-access-token failed: not logged in",
        },
        Case {
            name: "gcloud prints nothing",
            token: None,
            gcloud: ("FAKE_GCLOUD_TOKEN", ""),
            code: 1,
            expected: "printed an empty token",
        },
    ];
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bin");
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    for case in cases {
        // A dry run sends nothing, so the default endpoint is safe to use.
        let mut command = rsync();
        command
            .arg(source.path())
            .args(["gs://bucket", "--dry-run"])
            .env("PATH", &fixtures)
            .env(case.gcloud.0, case.gcloud.1);
        if let Some(token) = case.token {
            command.env("GCS_ACCESS_TOKEN", token);
        }
        let (code, stdout, stderr) = text(&command.output().await.unwrap());

        assert_eq!(code, Some(case.code), "{}: {stderr}", case.name);
        let output = if case.code == 0 { stdout } else { stderr };
        assert!(output.contains(case.expected), "{}: {output}", case.name);
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn sends_only_a_given_token_to_a_custom_endpoint() {
    struct Case {
        name: &'static str,
        token: Option<&'static str>,
        code: i32,
        expected: &'static str,
    }
    let cases = [
        Case {
            name: "no token",
            token: None,
            code: 1,
            expected: "a custom --endpoint needs --token or GCS_ACCESS_TOKEN",
        },
        Case {
            name: "empty token",
            token: Some(""),
            code: 1,
            expected: "a custom --endpoint needs --token or GCS_ACCESS_TOKEN",
        },
        Case {
            name: "token from the environment",
            token: Some("from-env"),
            code: 0,
            expected: "Bearer from-env",
        },
    ];
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bin");
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        let endpoint = serve(Arc::clone(&bucket)).await;

        let mut command = rsync();
        command
            .arg(source.path())
            .args(["gs://bucket", "--endpoint", &endpoint])
            .env("PATH", &fixtures)
            .env("FAKE_GCLOUD_ERROR", "gcloud must not be called");
        if let Some(token) = case.token {
            command.env("GCS_ACCESS_TOKEN", token);
        }
        let (code, _, stderr) = text(&command.output().await.unwrap());

        assert_eq!(code, Some(case.code), "{}: {stderr}", case.name);
        let objects = bucket.objects.lock().unwrap();
        if case.code == 0 {
            assert_eq!(
                objects["robots.txt"].authorization.as_deref(),
                Some(case.expected),
                "{}",
                case.name
            );
        } else {
            assert!(stderr.contains(case.expected), "{}: {stderr}", case.name);
            assert!(!stderr.contains("gcloud must not be called"), "{stderr}");
            assert!(objects.is_empty(), "{}", case.name);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requires_https_unless_the_endpoint_is_loopback() {
    struct Case {
        endpoint: &'static str,
        accepted: bool,
    }
    let cases = [
        Case {
            endpoint: "http://example.com",
            accepted: false,
        },
        Case {
            endpoint: "http://10.0.0.1",
            accepted: false,
        },
        Case {
            endpoint: "http://127.0.0.1:1",
            accepted: true,
        },
        Case {
            endpoint: "http://localhost:1",
            accepted: true,
        },
        Case {
            endpoint: "http://[::1]:1",
            accepted: true,
        },
        Case {
            endpoint: "https://example.com",
            accepted: true,
        },
    ];
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    for case in cases {
        // A dry run sends nothing, so it only fails on the endpoint itself.
        let output = rsync()
            .arg(source.path())
            .args(["gs://bucket", "--dry-run", "--token", "secret"])
            .args(["--endpoint", case.endpoint])
            .output()
            .await
            .unwrap();
        let (code, _, stderr) = text(&output);

        assert_eq!(
            code == Some(0),
            case.accepted,
            "{}: {stderr}",
            case.endpoint
        );
        if !case.accepted {
            assert!(
                stderr.contains("must use https"),
                "{}: {stderr}",
                case.endpoint
            );
        }
    }
}
