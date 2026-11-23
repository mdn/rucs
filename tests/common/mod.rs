// Each test crate uses a different subset.
#![allow(dead_code, unused_imports)]

pub use std::collections::HashMap;
pub use std::io::Read;
pub use std::path::Path;
pub use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
pub use std::sync::{Arc, Mutex};
pub use std::time::Duration;

pub use axum::Json;
pub use axum::Router;
pub use axum::body::Bytes;
pub use axum::extract::{Path as UrlPath, Query, State};
pub use axum::http::{HeaderMap, StatusCode};
pub use axum::response::{IntoResponse, Response};
pub use axum::routing::{get, put};
pub use base64::Engine;
pub use base64::engine::general_purpose::STANDARD;
pub use flate2::read::GzDecoder;
pub use rucs::limiter::Bounds;
pub use rucs::order::Order;
pub use rucs::{Compression, Config, Deletion, Obsolete, Prefix, Scope, run};

pub const MAX_THROTTLES_PER_OBJECT: usize = 3;

pub struct Object {
    pub generation: u64,
    pub body: Bytes,
    pub content_type: String,
    pub content_encoding: Option<String>,
    pub cache_control: Option<String>,
    pub hash: Option<String>,
    pub content_length: Option<String>,
}

#[derive(Default)]
pub struct Bucket {
    pub objects: Mutex<HashMap<String, Object>>,
    pub in_flight: AtomicUsize,
    pub peak_in_flight: AtomicUsize,
    /// Requests beyond this many concurrent ones get a 429, at most
    /// `MAX_THROTTLES_PER_OBJECT` times per object so slow runners cannot exhaust the attempts.
    pub capacity: Option<usize>,
    pub throttled: Mutex<HashMap<String, usize>>,
    pub reject_all_with: Option<StatusCode>,
    /// Answers each object's first request with `429` and `Retry-After: 0`.
    pub retry_after_zero_once: bool,
    /// Answers each object's first request with this status.
    pub fail_once_with: Option<StatusCode>,
    pub next_generation: AtomicU64,
    /// Objects per listing page, to exercise pagination.
    pub list_page_size: Option<usize>,
    /// After the last listing page, replaced by a new generation.
    pub replace_after_list: Mutex<Vec<String>>,
    /// After the last listing page, deleted.
    pub remove_after_list: Mutex<Vec<String>>,
    pub deletes: AtomicUsize,
    pub reject_lists_with: Option<StatusCode>,
    pub reject_deletes_with: Option<StatusCode>,
}

impl Bucket {
    pub fn seed(&self, keys: &[&str]) {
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

    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self.objects.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }
}

pub async fn put_object(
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

pub async fn list_objects(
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

pub async fn delete_object(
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

pub async fn serve(bucket: Arc<Bucket>) -> String {
    let app = Router::new()
        .route("/storage/v1/b/{bucket}/o", get(list_objects))
        .route("/{bucket}/{*key}", put(put_object).delete(delete_object))
        .with_state(bucket);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    endpoint
}

pub fn config(source: &Path, endpoint: String) -> Config {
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

pub fn write_files(root: &Path, count: usize) {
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

/// How a stub endpoint breaks the HTTP exchange.
#[derive(Clone, Copy)]
pub enum Broken {
    Refused,
    Silent,
    Closed,
    TruncatedBody,
}

pub async fn serve_broken(broken: Broken) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    if let Broken::Refused = broken {
        return endpoint;
    }
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let _ = stream.read(&mut [0; 4096]).await;
                match broken {
                    Broken::Refused | Broken::Closed => {}
                    Broken::Silent => std::future::pending::<()>().await,
                    Broken::TruncatedBody => {
                        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc";
                        let _ = stream.write_all(response).await;
                    }
                }
            });
        }
    });
    endpoint
}
