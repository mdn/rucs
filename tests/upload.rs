use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use flate2::read::GzDecoder;
use rucs::limiter::Bounds;
use rucs::order::Order;
use rucs::{Compression, Config, Deletion, Obsolete, Prefix, Scope, run};

const MAX_THROTTLES_PER_OBJECT: usize = 3;

struct Object {
    generation: u64,
    body: Bytes,
    content_type: String,
    content_encoding: Option<String>,
    cache_control: Option<String>,
    hash: Option<String>,
    content_length: Option<String>,
}

#[derive(Default)]
struct Bucket {
    objects: Mutex<HashMap<String, Object>>,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    /// Requests beyond this many concurrent ones get a 429, at most
    /// `MAX_THROTTLES_PER_OBJECT` times per object so slow runners cannot exhaust the attempts.
    capacity: Option<usize>,
    throttled: Mutex<HashMap<String, usize>>,
    reject_all_with: Option<StatusCode>,
    /// Answers each object's first request with `429` and `Retry-After: 0`.
    retry_after_zero_once: bool,
    /// Answers each object's first request with this status.
    fail_once_with: Option<StatusCode>,
    next_generation: AtomicU64,
    /// Objects per listing page, to exercise pagination.
    list_page_size: Option<usize>,
    /// After the last listing page, replaced by a new generation.
    replace_after_list: Mutex<Vec<String>>,
    /// After the last listing page, deleted.
    remove_after_list: Mutex<Vec<String>>,
    deletes: AtomicUsize,
    reject_lists_with: Option<StatusCode>,
    reject_deletes_with: Option<StatusCode>,
}

impl Bucket {
    fn seed(&self, keys: &[&str]) {
        for key in keys {
            self.objects.lock().unwrap().insert(
                (*key).to_owned(),
                Object {
                    generation: self.next_generation.fetch_add(1, Ordering::SeqCst),
                    body: Bytes::from_static(b"old"),
                    content_type: String::new(),
                    content_encoding: None,
                    cache_control: None,
                    hash: None,
                    content_length: None,
                },
            );
        }
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self.objects.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }
}

async fn put_object(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(status) = bucket.reject_all_with {
        return status.into_response();
    }
    if bucket.retry_after_zero_once {
        let mut throttled = bucket.throttled.lock().unwrap();
        let count = throttled.entry(key.clone()).or_default();
        if *count == 0 {
            *count += 1;
            return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "0")]).into_response();
        }
    }
    if let Some(status) = bucket.fail_once_with {
        let mut throttled = bucket.throttled.lock().unwrap();
        let count = throttled.entry(key.clone()).or_default();
        if *count == 0 {
            *count += 1;
            return status.into_response();
        }
    }
    let in_flight = bucket.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    bucket.peak_in_flight.fetch_max(in_flight, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(5)).await;
    bucket.in_flight.fetch_sub(1, Ordering::SeqCst);
    if bucket.capacity.is_some_and(|capacity| in_flight > capacity) {
        let mut throttled = bucket.throttled.lock().unwrap();
        let count = throttled.entry(key.clone()).or_default();
        if *count < MAX_THROTTLES_PER_OBJECT {
            *count += 1;
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
    }
    let header = |name: &str| {
        headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    let generation = bucket.next_generation.fetch_add(1, Ordering::SeqCst);
    bucket.objects.lock().unwrap().insert(
        key,
        Object {
            generation,
            body,
            content_type: header("content-type").unwrap_or_default(),
            content_encoding: header("content-encoding"),
            cache_control: header("cache-control"),
            hash: header("x-goog-hash"),
            content_length: header("content-length"),
        },
    );
    StatusCode::OK.into_response()
}

async fn list_objects(
    State(bucket): State<Arc<Bucket>>,
    UrlPath(_bucket): UrlPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if let Some(status) = bucket.reject_lists_with {
        return status.into_response();
    }
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let requested = query
        .get("maxResults")
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000);
    let size = bucket
        .list_page_size
        .map_or(requested, |size| size.min(requested));
    let start: usize = query
        .get("pageToken")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);

    let mut listed: Vec<(String, u64)> = bucket
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, _)| name.starts_with(&prefix))
        .map(|(name, object)| (name.clone(), object.generation))
        .collect();
    listed.sort();
    let items: Vec<_> = listed
        .iter()
        .skip(start)
        .take(size)
        .map(|(name, generation)| serde_json::json!({"name": name, "generation": generation.to_string()}))
        .collect();
    let next = (start + size < listed.len()).then(|| (start + size).to_string());
    if next.is_none() {
        let mut objects = bucket.objects.lock().unwrap();
        for key in bucket.replace_after_list.lock().unwrap().iter() {
            if let Some(object) = objects.get_mut(key) {
                object.generation = bucket.next_generation.fetch_add(1, Ordering::SeqCst);
            }
        }
        for key in bucket.remove_after_list.lock().unwrap().iter() {
            objects.remove(key);
        }
    }
    Json(serde_json::json!({"items": items, "nextPageToken": next})).into_response()
}

async fn delete_object(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    bucket.deletes.fetch_add(1, Ordering::SeqCst);
    if let Some(status) = bucket.reject_deletes_with {
        return status.into_response();
    }
    let mut objects = bucket.objects.lock().unwrap();
    let Some(object) = objects.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let expected = headers
        .get("x-goog-if-generation-match")
        .map(|value| value.to_str().unwrap().to_owned());
    if expected.is_some_and(|expected| expected != object.generation.to_string()) {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    objects.remove(&key);
    StatusCode::NO_CONTENT.into_response()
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

fn config(source: &Path, endpoint: String) -> Config {
    Config {
        source: source.to_owned(),
        bucket: "bucket".into(),
        scope: Scope::Prefix {
            prefix: Prefix::new("deployments/1").unwrap(),
            delete_obsolete: None,
        },
        endpoint,
        token: "token".into(),
        cache_control: Some("public, max-age=3600".into()),
        compression: Compression::Gzip(6),
        crc32c: true,
        concurrency: Bounds::new(64, 2, 128).unwrap(),
        order: Order::Random,
        max_attempts: 10,
        backoff_base: Duration::from_millis(5),
        timeout: Duration::from_secs(10),
        stats_interval: Duration::from_millis(100),
        stats_file: None,
    }
}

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

fn write_files(root: &Path, count: usize) {
    for i in 0..count {
        let dir = root.join(format!("en-us/docs/page {i}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("index.html"),
            format!("<p>page {i}</p>").repeat(50),
        )
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn uploads_tree_with_metadata() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 50);
    std::fs::write(source.path().join("logo.png"), [0x89, b'P', b'N', b'G']).unwrap();
    let stats_dir = tempfile::tempdir().unwrap();
    let stats_file = stats_dir.path().join("stats.csv");

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.stats_file = Some(stats_file.clone());
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 51);
    assert_eq!(summary.upload.failed, 0);
    assert_eq!(summary.upload.retries, 0);
    assert!(summary.upload.wire_bytes < summary.upload.raw_bytes);

    let objects = bucket.objects.lock().unwrap();
    assert_eq!(objects.len(), 51);

    let page = &objects["deployments/1/en-us/docs/page 7/index.html"];
    assert_eq!(page.content_type, "text/html");
    assert_eq!(page.content_encoding.as_deref(), Some("gzip"));
    assert_eq!(page.cache_control.as_deref(), Some("public, max-age=3600"));
    let mut html = String::new();
    GzDecoder::new(&page.body[..])
        .read_to_string(&mut html)
        .unwrap();
    assert_eq!(html, "<p>page 7</p>".repeat(50));

    let logo = &objects["deployments/1/logo.png"];
    assert_eq!(logo.content_type, "image/png");
    assert_eq!(logo.content_encoding, None);
    assert_eq!(&logo.body[..], [0x89, b'P', b'N', b'G']);

    // Computed over the stored (gzipped) bytes.
    for (key, object) in objects.iter() {
        let expected = STANDARD.encode(crc32c::crc32c(&object.body).to_be_bytes());
        assert_eq!(
            object.hash.as_deref(),
            Some(format!("crc32c={expected}").as_str()),
            "{key}"
        );
    }

    let csv = std::fs::read_to_string(&stats_file).unwrap();
    assert!(csv.starts_with("elapsed_s,files,files_per_s,wire_mb_per_s,raw_mb_per_s,"));
}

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

#[tokio::test(flavor = "multi_thread")]
async fn stays_within_max_concurrency() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 300);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.concurrency = Bounds::new(4, 2, 8).unwrap();
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 300);
    let peak = bucket.peak_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=8).contains(&peak),
        "peak of {peak} concurrent requests"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn backs_off_and_completes_when_throttled() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 600);

    // No capacity at all, so the throttling does not depend on how fast the runner sends.
    let bucket = Arc::new(Bucket {
        capacity: Some(0),
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 600);
    assert_eq!(summary.upload.failed, 0);
    assert_eq!(bucket.objects.lock().unwrap().len(), 600);
    assert_eq!(
        summary.upload.retries,
        600 * MAX_THROTTLES_PER_OBJECT as u64
    );
    assert_eq!(
        summary.upload.retry_causes.get("429"),
        Some(&summary.upload.retries)
    );
    assert!(
        summary.upload.limit_decreases > 0,
        "expected the limit to drop"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_on_rejected_credentials_and_exhausted_retries() {
    struct Case {
        status: StatusCode,
        expected: &'static str,
    }
    let cases = [
        Case {
            status: StatusCode::UNAUTHORIZED,
            expected: "401 Unauthorized",
        },
        Case {
            status: StatusCode::NOT_FOUND,
            expected: "404 Not Found",
        },
        Case {
            status: StatusCode::SERVICE_UNAVAILABLE,
            expected: "gave up after 3 attempts: 503 Service Unavailable",
        },
        Case {
            status: StatusCode::PRECONDITION_FAILED,
            expected: "gave up after 3 attempts: 412 Precondition Failed",
        },
        Case {
            status: StatusCode::CONFLICT,
            expected: "gave up after 3 attempts: 409 Conflict",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            reject_all_with: Some(case.status),
            ..Default::default()
        });
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.max_attempts = 3;
        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.status);
        assert!(bucket.objects.lock().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_when_source_is_a_file() {
    let source = tempfile::tempdir().unwrap();
    let file = source.path().join("index.html");
    std::fs::write(&file, "<p>hi</p>").unwrap();

    let bucket = Arc::new(Bucket::default());
    let error = format!(
        "{:#}",
        run(config(&file, serve(Arc::clone(&bucket)).await))
            .await
            .unwrap_err()
    );

    assert!(error.contains("is not a directory"), "{error}");
    assert!(bucket.objects.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn uploads_symlinked_files() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    std::fs::write(target.path().join("real.txt"), "linked").unwrap();
    std::os::unix::fs::symlink(
        target.path().join("real.txt"),
        source.path().join("link.txt"),
    )
    .unwrap();

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.compression = Compression::None;
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 1);
    let objects = bucket.objects.lock().unwrap();
    assert_eq!(&objects["deployments/1/link.txt"].body[..], b"linked");
}

#[tokio::test(flavor = "multi_thread")]
async fn omits_crc32c_when_disabled() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.crc32c = false;
    run(config).await.unwrap();

    let objects = bucket.objects.lock().unwrap();
    assert_eq!(objects.len(), 3);
    assert!(objects.values().all(|object| object.hash.is_none()));
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_before_uploading_when_stats_file_cannot_be_created() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.stats_file = Some(source.path().join("missing/stats.csv"));
    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("cannot create stats file"), "{error}");
    assert!(bucket.objects.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_after_zero_retry_after() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 20);

    let bucket = Arc::new(Bucket {
        retry_after_zero_once: true,
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 20);
    assert_eq!(summary.upload.retry_causes.get("429"), Some(&20));
}

#[tokio::test(flavor = "multi_thread")]
async fn cuts_concurrency_only_on_backpressure() {
    struct Case {
        status: StatusCode,
        cuts: bool,
    }
    let cases = [
        Case {
            status: StatusCode::CONFLICT,
            cuts: false,
        },
        Case {
            status: StatusCode::PRECONDITION_FAILED,
            cuts: true,
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            fail_once_with: Some(case.status),
            ..Default::default()
        });
        let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
            .await
            .unwrap();

        let cause = case.status.as_u16().to_string();
        assert_eq!(summary.upload.files, 20, "{cause}");
        assert_eq!(summary.upload.retries, 20, "{cause}");
        assert!(
            summary
                .upload
                .retry_causes
                .keys()
                .all(|key| key.starts_with(&cause)),
            "{cause}: {:?}",
            summary.upload.retry_causes
        );
        assert_eq!(summary.upload.limit_decreases > 0, case.cuts, "{cause}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_content_length_for_empty_files() {
    struct Case {
        compression: Compression,
        file: &'static str,
    }
    let cases = [
        Case {
            compression: Compression::None,
            file: "empty.css",
        },
        // Already-compressed formats are never gzipped.
        Case {
            compression: Compression::Gzip(6),
            file: "empty.png",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        std::fs::write(source.path().join(case.file), "").unwrap();

        let bucket = Arc::new(Bucket::default());
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.compression = case.compression;
        run(config).await.unwrap();

        let objects = bucket.objects.lock().unwrap();
        let object = &objects[&format!("deployments/1/{}", case.file)];
        assert_eq!(object.content_length.as_deref(), Some("0"), "{}", case.file);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stores_compressible_files_with_content_encoding() {
    struct Case {
        compression: Compression,
        encoding: Option<&'static str>,
    }
    let cases = [
        Case {
            compression: Compression::None,
            encoding: None,
        },
        Case {
            compression: Compression::Gzip(1),
            encoding: Some("gzip"),
        },
        Case {
            compression: Compression::Zstd(3),
            encoding: Some("zstd"),
        },
    ];
    let html = "<p>page</p>".repeat(50);
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        std::fs::write(source.path().join("index.html"), &html).unwrap();

        let bucket = Arc::new(Bucket::default());
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.compression = case.compression;
        run(config).await.unwrap();

        let objects = bucket.objects.lock().unwrap();
        let object = &objects["deployments/1/index.html"];
        let label = format!("{:?}", case.compression);
        assert_eq!(object.content_encoding.as_deref(), case.encoding, "{label}");
        let decoded = match case.encoding {
            None => object.body.to_vec(),
            Some("gzip") => {
                let mut decoded = Vec::new();
                GzDecoder::new(&object.body[..])
                    .read_to_end(&mut decoded)
                    .unwrap();
                decoded
            }
            Some(_) => zstd::decode_all(&object.body[..]).unwrap(),
        };
        assert_eq!(decoded, html.as_bytes(), "{label}");
    }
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
