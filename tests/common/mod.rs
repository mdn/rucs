// Each test crate uses a different subset.
#![allow(dead_code, unused_imports)]

pub use std::collections::{HashMap, VecDeque};
pub use std::io::Read;
pub use std::path::Path;
pub use std::sync::atomic::{AtomicUsize, Ordering};
pub use std::sync::{Arc, Mutex};
pub use std::time::{Duration, Instant};

pub use axum::Router;
pub use axum::body::Bytes;
pub use axum::extract::{Path as UrlPath, State};
pub use axum::http::{HeaderMap, StatusCode};
pub use axum::response::{IntoResponse, Response};
pub use axum::routing::put;
pub use base64::Engine;
pub use base64::engine::general_purpose::STANDARD;
pub use flate2::read::GzDecoder;
pub use rucs::limiter::Bounds;
pub use rucs::order::Order;
pub use rucs::{Compression, Config, run};

pub const MAX_THROTTLES_PER_OBJECT: usize = 3;

pub struct Object {
    pub body: Bytes,
    pub content_type: String,
    pub content_encoding: Option<String>,
    pub cache_control: Option<String>,
    pub hash: Option<String>,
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
}

impl Bucket {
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
    bucket.objects.lock().unwrap().insert(
        key,
        Object {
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

pub async fn serve(bucket: Arc<Bucket>) -> String {
    let app = Router::new()
        .route("/{bucket}/{*key}", put(put_object))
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
        prefix: "deployments/1".into(),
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
}

pub async fn serve_broken(broken: Broken) -> String {
    use tokio::io::AsyncReadExt;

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
                if let Broken::Silent = broken {
                    std::future::pending::<()>().await;
                }
            });
        }
    });
    endpoint
}
