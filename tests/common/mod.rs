// Each test crate uses a different subset.
#![allow(dead_code, unused_imports)]

pub use std::collections::{HashMap, VecDeque};
pub use std::io::Read;
pub use std::path::Path;
pub use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
pub use std::sync::{Arc, Mutex};
pub use std::time::{Duration, Instant};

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
pub use rucs::{Compression, Config, DeleteUnmatched, Deletion, Prefix, Source, Target, run};

pub const MAX_THROTTLES_PER_OBJECT: usize = 3;

pub fn crc32c_of(body: &[u8]) -> String {
    STANDARD.encode(crc32c::crc32c(body).to_be_bytes())
}

pub struct Object {
    pub generation: u64,
    pub body: Bytes,
    pub content_type: String,
    pub content_encoding: Option<String>,
    pub cache_control: Option<String>,
    pub hash: Option<String>,
    /// Base64 big-endian CRC32C of `body`, as computed by the server.
    pub crc32c: String,
    /// Length of `body`, as Cloud Storage lists it.
    pub size: Option<String>,
    pub content_length: Option<String>,
    pub authorization: Option<String>,
}

/// A scripted response, optionally with a `Retry-After` in seconds.
#[derive(Clone, Copy)]
pub struct Answer {
    pub status: StatusCode,
    pub retry_after: Option<u64>,
}

impl Answer {
    pub fn retry_after(status: StatusCode, seconds: u64) -> Self {
        Self {
            status,
            retry_after: Some(seconds),
        }
    }
}

impl From<StatusCode> for Answer {
    fn from(status: StatusCode) -> Self {
        Self {
            status,
            retry_after: None,
        }
    }
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        match self.retry_after {
            Some(seconds) => (self.status, [("retry-after", seconds.to_string())]).into_response(),
            None => self.status.into_response(),
        }
    }
}

pub struct Rejection {
    pub key: String,
    pub answer: Answer,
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
    /// Answers every attempt at one object.
    pub reject_object_with: Option<Rejection>,
    /// Answers the first requests overall with these answers, in order.
    pub first_answers: Mutex<VecDeque<Answer>>,
    /// Answers each object's first request.
    pub fail_once_with: Option<Answer>,
    /// When each object's requests arrived, in order.
    pub arrivals: Mutex<HashMap<String, Vec<Instant>>>,
    pub next_generation: AtomicU64,
    /// Objects per listing page, to exercise pagination.
    pub list_page_size: Option<usize>,
    /// After the last listing page, replaced by a new generation.
    pub replace_after_list: Mutex<Vec<String>>,
    /// After the last listing page, deleted.
    pub remove_after_list: Mutex<Vec<String>>,
    pub lists: AtomicUsize,
    pub puts: AtomicUsize,
    pub deletes: AtomicUsize,
    /// Lists every object under the prefix for each range, as a server ignoring the offsets would.
    pub ignore_list_offsets: bool,
    pub reject_lists_with: Option<StatusCode>,
    pub reject_deletes_with: Option<StatusCode>,
    /// Objects whose deletion fails with `400`.
    pub undeletable: Vec<String>,
    /// With hierarchical namespace, the folder names (ending with `/`); `None` answers the folders API with `400`.
    pub folders: Option<Mutex<std::collections::BTreeSet<String>>>,
    /// Folders in the order they were deleted.
    pub deleted_folders: Mutex<Vec<String>>,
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
                    crc32c: crc32c_of(b"old"),
                    size: Some("3".into()),
                    content_length: None,
                    authorization: None,
                },
            );
        }
    }

    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self.objects.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }

    /// A bucket with hierarchical namespace, holding `keys` and their parent folders.
    pub fn with_folders(keys: &[&str]) -> Self {
        let mut folders = std::collections::BTreeSet::new();
        for key in keys {
            let mut end = 0;
            while let Some(slash) = key[end..].find('/') {
                end += slash + 1;
                folders.insert(key[..end].to_owned());
            }
        }
        let bucket = Self {
            folders: Some(Mutex::new(folders)),
            ..Self::default()
        };
        bucket.seed(keys);
        bucket
    }

    pub fn folder_names(&self) -> Vec<String> {
        let folders = self.folders.as_ref().unwrap().lock().unwrap();
        folders.iter().cloned().collect()
    }
}

pub async fn put_object(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    bucket.puts.fetch_add(1, Ordering::SeqCst);
    let attempt = {
        let mut arrivals = bucket.arrivals.lock().unwrap();
        let arrivals = arrivals.entry(key.clone()).or_default();
        arrivals.push(Instant::now());
        arrivals.len()
    };
    if let Some(status) = bucket.reject_all_with {
        return status.into_response();
    }
    if let Some(rejection) = &bucket.reject_object_with
        && rejection.key == key
    {
        return rejection.answer.into_response();
    }
    let first_answer = bucket.first_answers.lock().unwrap().pop_front();
    if let Some(answer) = first_answer {
        return answer.into_response();
    }
    if let Some(answer) = bucket.fail_once_with
        && attempt == 1
    {
        return answer.into_response();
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
            crc32c: crc32c_of(&body),
            size: Some(body.len().to_string()),
            body,
            content_type: header("content-type").unwrap_or_default(),
            content_encoding: header("content-encoding"),
            cache_control: header("cache-control"),
            hash: header("x-goog-hash"),
            content_length: header("content-length"),
            authorization: header("authorization"),
        },
    );
    StatusCode::OK.into_response()
}

pub async fn list_objects(
    State(bucket): State<Arc<Bucket>>,
    UrlPath(_bucket): UrlPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    bucket.lists.fetch_add(1, Ordering::SeqCst);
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

    let mut listed: Vec<(String, serde_json::Value)> = bucket
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, _)| name.starts_with(&prefix))
        .filter(|(name, _)| {
            bucket.ignore_list_offsets
                || query.get("startOffset").is_none_or(|start| *name >= start)
        })
        .filter(|(name, _)| {
            bucket.ignore_list_offsets || query.get("endOffset").is_none_or(|end| *name < end)
        })
        .map(|(name, object)| {
            let mut item = serde_json::json!({
                "name": name,
                "generation": object.generation.to_string(),
                "crc32c": object.crc32c,
            });
            if let Some(size) = &object.size {
                item["size"] = size.as_str().into();
            }
            let optional = [
                ("contentEncoding", object.content_encoding.as_deref()),
                ("cacheControl", object.cache_control.as_deref()),
                ("contentType", Some(object.content_type.as_str())),
            ];
            for (field, value) in optional {
                if let Some(value) = value.filter(|value| !value.is_empty()) {
                    item[field] = value.into();
                }
            }
            (name.clone(), item)
        })
        .collect();
    listed.sort_by(|a, b| a.0.cmp(&b.0));
    let mut prefixes = std::collections::BTreeSet::new();
    if query.get("delimiter").is_some_and(|d| d == "/") {
        listed.retain(|(name, _)| match name[prefix.len()..].find('/') {
            Some(slash) => {
                prefixes.insert(name[..prefix.len() + slash + 1].to_owned());
                false
            }
            None => true,
        });
    }
    // On the first page only, which real listings do not guarantee.
    let prefixes: Vec<_> = prefixes.into_iter().filter(|_| start == 0).collect();
    let items: Vec<_> = listed
        .iter()
        .skip(start)
        .take(size)
        .map(|(_, item)| item.clone())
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
    Json(serde_json::json!({"items": items, "prefixes": prefixes, "nextPageToken": next}))
        .into_response()
}

pub async fn list_folders(
    State(bucket): State<Arc<Bucket>>,
    UrlPath(_bucket): UrlPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(folders) = &bucket.folders else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    bucket.lists.fetch_add(1, Ordering::SeqCst);
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let delimited = query.get("delimiter").is_some_and(|d| d == "/");
    let start: usize = query
        .get("pageToken")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let size = bucket.list_page_size.unwrap_or(1000);
    let listed: Vec<String> = folders
        .lock()
        .unwrap()
        .iter()
        .filter(|name| name.starts_with(&prefix))
        .filter(|name| query.get("startOffset").is_none_or(|start| *name >= start))
        .filter(|name| query.get("endOffset").is_none_or(|end| *name < end))
        // With a delimiter, the prefix itself and the folders one level below it.
        .filter(|name| !delimited || !name[prefix.len()..].trim_end_matches('/').contains('/'))
        .cloned()
        .collect();
    let items: Vec<_> = listed
        .iter()
        .skip(start)
        .take(size)
        .map(|name| serde_json::json!({"name": name}))
        .collect();
    let next = (start + size < listed.len()).then(|| (start + size).to_string());
    Json(serde_json::json!({"items": items, "nextPageToken": next})).into_response()
}

pub async fn delete_folder(
    State(bucket): State<Arc<Bucket>>,
    UrlPath((_bucket, folder)): UrlPath<(String, String)>,
) -> Response {
    let Some(folders) = &bucket.folders else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut folders = folders.lock().unwrap();
    if !folders.contains(&folder) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let below = |name: &String| name.starts_with(&folder) && *name != folder;
    if folders.iter().any(below) || bucket.objects.lock().unwrap().keys().any(below) {
        return StatusCode::CONFLICT.into_response();
    }
    folders.remove(&folder);
    bucket.deleted_folders.lock().unwrap().push(folder);
    StatusCode::NO_CONTENT.into_response()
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
    if bucket.undeletable.contains(&key) {
        return StatusCode::BAD_REQUEST.into_response();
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
        .route("/storage/v1/b/{bucket}/folders", get(list_folders))
        .route(
            "/storage/v1/b/{bucket}/folders/{folder}",
            axum::routing::delete(delete_folder),
        )
        .route("/{bucket}/{*key}", put(put_object).delete(delete_object))
        .with_state(bucket);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    endpoint
}

/// Serves each bucket under its name, for uploads to several targets.
pub async fn serve_buckets(buckets: &[(&str, Arc<Bucket>)]) -> String {
    type Buckets = Arc<HashMap<String, Arc<Bucket>>>;
    let bucket = |buckets: &Buckets, name: &str| State(Arc::clone(&buckets[name]));
    let app = Router::new()
        .route(
            "/storage/v1/b/{bucket}/o",
            get(
                move |State(buckets): State<Buckets>, UrlPath(name): UrlPath<String>, query| async move {
                    list_objects(bucket(&buckets, &name), UrlPath(name), query).await
                },
            ),
        )
        .route(
            "/storage/v1/b/{bucket}/folders",
            get(
                move |State(buckets): State<Buckets>, UrlPath(name): UrlPath<String>, query| async move {
                    list_folders(bucket(&buckets, &name), UrlPath(name), query).await
                },
            ),
        )
        .route(
            "/storage/v1/b/{bucket}/folders/{folder}",
            axum::routing::delete(
                move |State(buckets): State<Buckets>,
                      UrlPath((name, folder)): UrlPath<(String, String)>| async move {
                    delete_folder(bucket(&buckets, &name), UrlPath((name, folder))).await
                },
            ),
        )
        .route(
            "/{bucket}/{*key}",
            put(
                move |State(buckets): State<Buckets>,
                      UrlPath((name, key)): UrlPath<(String, String)>,
                      headers,
                      body| async move {
                    put_object(bucket(&buckets, &name), UrlPath((name, key)), headers, body).await
                },
            )
            .delete(
                move |State(buckets): State<Buckets>,
                      UrlPath((name, key)): UrlPath<(String, String)>,
                      headers| async move {
                    delete_object(bucket(&buckets, &name), UrlPath((name, key)), headers).await
                },
            ),
        )
        .with_state(Arc::new(
            buckets
                .iter()
                .map(|(name, bucket)| ((*name).to_owned(), Arc::clone(bucket)))
                .collect::<HashMap<_, _>>(),
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    endpoint
}

/// A target below `prefix` in `bucket`, deleting unmatched objects if `unmatched` is given.
pub fn target(bucket: &str, prefix: &str, unmatched: Option<DeleteUnmatched>) -> Target {
    Target {
        bucket: bucket.into(),
        prefix: prefix.into(),
        delete_unmatched: unmatched,
    }
}

pub fn config(source: &Path, endpoint: String) -> Config {
    Config {
        source: Source::Directory(source.to_owned()),
        targets: vec![target("bucket", "deployments/1", None)],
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
        dry_run: false,
        skip_unchanged: false,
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
