// Each test crate uses a different subset.
#![allow(dead_code, unused_imports)]

pub use std::collections::{HashMap, VecDeque};
pub use std::io::Read;
pub use std::path::Path;
pub use std::sync::atomic::{AtomicUsize, Ordering};
pub use std::sync::{Arc, Mutex};
pub use std::time::Duration;

pub use axum::Router;
pub use axum::body::Bytes;
pub use axum::extract::{Path as UrlPath, State};
pub use axum::http::{HeaderMap, StatusCode};
pub use axum::response::{IntoResponse, Response};
pub use axum::routing::put;
pub use base64::Engine;
pub use base64::engine::general_purpose::STANDARD;
pub use flate2::read::GzDecoder;
pub use rucs::{Compression, Config, run};

pub struct Object {
    pub body: Bytes,
    pub content_type: String,
    pub content_encoding: Option<String>,
    pub cache_control: Option<String>,
    pub hash: Option<String>,
    pub content_length: Option<String>,
    pub authorization: Option<String>,
}

#[derive(Default)]
pub struct Bucket {
    pub objects: Mutex<HashMap<String, Object>>,
    pub in_flight: AtomicUsize,
    pub peak_in_flight: AtomicUsize,
    pub reject_all_with: Option<StatusCode>,
    /// The first requests overall are answered with these statuses, in order.
    pub first_answers: Mutex<VecDeque<StatusCode>>,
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
    let first_answer = bucket.first_answers.lock().unwrap().pop_front();
    if let Some(status) = first_answer {
        return status.into_response();
    }
    let in_flight = bucket.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    bucket.peak_in_flight.fetch_max(in_flight, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(5)).await;
    bucket.in_flight.fetch_sub(1, Ordering::SeqCst);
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
        concurrency: 64,
        timeout: Duration::from_secs(10),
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
