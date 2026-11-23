use std::collections::BTreeMap;
use std::path::Path;
use std::process::Output;
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::Router;
use axum::extract::{Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, put};
use tokio::process::Command;

#[derive(Default)]
struct Bucket {
    /// `Authorization` header by object name.
    objects: Mutex<BTreeMap<String, String>>,
    reject_all_with: Option<StatusCode>,
}

async fn put_object(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
    headers: HeaderMap,
) -> StatusCode {
    if let Some(status) = bucket.reject_all_with {
        return status;
    }
    let authorization = headers["authorization"].to_str().unwrap().to_owned();
    bucket.objects.lock().unwrap().insert(key, authorization);
    StatusCode::OK
}

async fn list_objects(State(bucket): State<Arc<Bucket>>) -> Json<serde_json::Value> {
    let objects = bucket.objects.lock().unwrap();
    let items: Vec<_> = objects
        .keys()
        .map(|name| serde_json::json!({"name": name, "generation": "1"}))
        .collect();
    Json(serde_json::json!({"items": items}))
}

async fn delete_object(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
) -> StatusCode {
    bucket.objects.lock().unwrap().remove(&key);
    StatusCode::NO_CONTENT
}

async fn serve(bucket: Arc<Bucket>) -> String {
    let app = Router::new()
        .route("/storage/v1/b/{bucket}/o", get(list_objects))
        .route("/{bucket}/{*key}", put(put_object).delete(delete_object))
        .with_state(bucket);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    endpoint
}

fn rucs() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rucs"));
    command.env_remove("GCS_ACCESS_TOKEN");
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

    let output = rucs()
        .arg(source.path())
        .args(["gs://bucket/deployments/1/", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .output()
        .await
        .unwrap();

    let (code, stdout, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(stdout.contains("Uploaded 2 files (0 failed)"), "{stdout}");
    let expected = ["deployments/1/docs/index.html", "deployments/1/robots.txt"]
        .map(|key| (key.to_owned(), "Bearer secret".to_owned()));
    assert_eq!(*bucket.objects.lock().unwrap(), BTreeMap::from(expected));
}

#[tokio::test(flavor = "multi_thread")]
async fn exits_1_when_uploads_are_rejected() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket {
        reject_all_with: Some(StatusCode::FORBIDDEN),
        ..Default::default()
    });
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rucs()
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
    assert!(!stderr.contains("secret"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_obsolete_objects_unless_kept_or_dry_run() {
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
            args: &["--delete-obsolete", "--keep", "static"],
            stderr: "deleting 1 obsolete objects under deployments/1/",
            stdout: "obsolete: 1 found",
            remaining: &[
                "deployments/1/docs/index.html",
                "deployments/1/robots.txt",
                "deployments/1/static/kept.js",
            ],
        },
        Case {
            name: "dry run",
            args: &["--delete-obsolete", "--dry-run"],
            stderr: "would delete 2 obsolete objects under deployments/1/",
            stdout: "none deleted (dry run)",
            remaining: &[
                "deployments/1/docs/index.html",
                "deployments/1/old.txt",
                "deployments/1/robots.txt",
                "deployments/1/static/kept.js",
            ],
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        for key in ["deployments/1/old.txt", "deployments/1/static/kept.js"] {
            let mut objects = bucket.objects.lock().unwrap();
            objects.insert(key.to_owned(), String::new());
        }
        let endpoint = serve(Arc::clone(&bucket)).await;

        let output = rucs()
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
        let objects = bucket.objects.lock().unwrap();
        let remaining: Vec<_> = objects.keys().map(String::as_str).collect();
        assert_eq!(remaining, case.remaining, "{}", case.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exits_1_when_the_source_has_no_files() {
    let source = tempfile::tempdir().unwrap();
    std::fs::create_dir(source.path().join("empty")).unwrap();
    let bucket = Arc::new(Bucket::default());
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rucs()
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
async fn truncates_long_obsolete_listings() {
    let source = tempfile::tempdir().unwrap();
    write_source(source.path());
    let bucket = Arc::new(Bucket::default());
    for i in 0..22 {
        let key = format!("deployments/1/old-{i:02}.txt");
        bucket.objects.lock().unwrap().insert(key, String::new());
    }
    let endpoint = serve(Arc::clone(&bucket)).await;

    let output = rucs()
        .arg(source.path())
        .args(["gs://bucket/deployments/1", "--token", "secret"])
        .args(["--endpoint", &endpoint])
        .args(["--delete-obsolete", "--dry-run"])
        .output()
        .await
        .unwrap();

    let (code, _, stderr) = text(&output);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(stderr.contains("  deployments/1/old-19.txt\n"), "{stderr}");
    assert!(!stderr.contains("old-20.txt"), "{stderr}");
    assert!(stderr.contains("  ... and 2 more\n"), "{stderr}");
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
            name: "missing arguments",
            args: &[],
            code: 2,
            stderr: "Usage:",
        },
        Case {
            name: "destination without scheme",
            args: &["dir", "bucket/prefix", "--token", "secret"],
            code: 1,
            stderr: "destination must start with gs://",
        },
        Case {
            name: "destination with parent segment",
            args: &["dir", "gs://bucket/a/../b", "--token", "secret"],
            code: 1,
            stderr: "destination prefix must not contain",
        },
        Case {
            name: "obsolete objects of a whole bucket",
            args: &[
                "dir",
                "gs://bucket",
                "--token",
                "secret",
                "--delete-obsolete",
            ],
            code: 1,
            stderr: "--delete-obsolete needs a destination prefix",
        },
        Case {
            name: "inverted concurrency bounds",
            args: &[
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
async fn falls_back_to_gcloud_without_a_token() {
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
            expected: "Bearer from-gcloud",
        },
        Case {
            name: "empty token",
            token: Some(""),
            gcloud: ("FAKE_GCLOUD_TOKEN", "from-gcloud"),
            code: 0,
            expected: "Bearer from-gcloud",
        },
        Case {
            name: "token from the environment",
            token: Some("from-env"),
            gcloud: ("FAKE_GCLOUD_ERROR", "must not be called"),
            code: 0,
            expected: "Bearer from-env",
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
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_source(source.path());
        let bucket = Arc::new(Bucket::default());
        let endpoint = serve(Arc::clone(&bucket)).await;

        let mut command = rucs();
        command
            .arg(source.path())
            .args(["gs://bucket", "--endpoint", &endpoint])
            .env("PATH", &fixtures)
            .env(case.gcloud.0, case.gcloud.1);
        if let Some(token) = case.token {
            command.env("GCS_ACCESS_TOKEN", token);
        }
        let (code, _, stderr) = text(&command.output().await.unwrap());

        assert_eq!(code, Some(case.code), "{}: {stderr}", case.name);
        if case.code == 0 {
            let objects = bucket.objects.lock().unwrap();
            assert_eq!(objects["robots.txt"], case.expected, "{}", case.name);
        } else {
            assert!(stderr.contains(case.expected), "{}: {stderr}", case.name);
        }
    }
}
