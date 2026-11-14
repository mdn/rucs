//! `rucs` is a command-line tool that uploads a directory to Google Cloud Storage.
//!
//! This library only backs the `rucs` binary and its tests. It is not a supported
//! API and changes without notice between releases; see the
//! [README](https://github.com/mdn/rucs#readme) for the command-line interface.

#[doc(hidden)]
pub mod conflicts;
#[doc(hidden)]
pub mod limiter;
#[doc(hidden)]
pub mod order;
#[doc(hidden)]
pub mod stats;

use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use flate2::write::GzEncoder;
use reqwest::header::{
    CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue, RETRY_AFTER,
};
use reqwest::{Client, RequestBuilder, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;
use walkdir::WalkDir;

use conflicts::Conflicts;
use limiter::{Bounds, Limiter};
use order::Order;
use stats::{PhaseTimes, Stats, Summary};

#[doc(hidden)]
pub const DEFAULT_ENDPOINT: &str = "https://storage.googleapis.com";

/// Formats that are already compressed, where compression only costs CPU.
const INCOMPRESSIBLE: &[&str] = &[
    "avif", "br", "gif", "gz", "ico", "jpeg", "jpg", "mp3", "mp4", "ogg", "pdf", "png", "webm",
    "webp", "woff", "woff2", "zip", "zst",
];

const MAX_BACKOFF: Duration = Duration::from_secs(30);
const CUT_INTERVAL: Duration = Duration::from_secs(3);
const CONFLICT_WINDOW: Duration = Duration::from_secs(2);
const MAX_REPORTED_FAILURES: usize = 20;
const LIST_PAGE_SIZE: usize = 1000;

#[doc(hidden)]
/// `Content-Encoding` to store compressible files with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    /// Level 1-9.
    Gzip(u32),
    /// Level 1-22.
    Zstd(i32),
}

#[doc(hidden)]
/// Deletes objects under the destination prefix that the upload did not write.
#[derive(Clone, Debug, Default)]
pub struct Obsolete {
    /// Prefixes relative to the destination whose objects are never deleted.
    pub keep: Vec<String>,
    /// Only report what would be deleted.
    pub dry_run: bool,
}

#[doc(hidden)]
/// What `Obsolete` found and did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Deletion {
    pub found: u64,
    pub deleted: u64,
    /// Replaced after listing, so left alone.
    pub changed: u64,
    pub dry_run: bool,
}

/// OAuth access token, kept out of `Debug` output.
#[doc(hidden)]
#[derive(Clone)]
pub struct Token(String);

impl<T: Into<String>> From<T> for Token {
    fn from(token: T) -> Self {
        Self(token.into())
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token(<redacted>)")
    }
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Config {
    pub source: PathBuf,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub token: Token,
    pub cache_control: Option<String>,
    pub compression: Compression,
    /// Send the CRC32C of each body so Cloud Storage rejects corrupted uploads.
    pub crc32c: bool,
    pub concurrency: Bounds,
    pub order: Order,
    pub max_attempts: u32,
    pub backoff_base: Duration,
    pub timeout: Duration,
    pub stats_interval: Duration,
    pub stats_file: Option<PathBuf>,
    /// Delete obsolete objects after a fully successful upload; needs a non-empty `prefix`.
    pub delete_obsolete: Option<Obsolete>,
}

struct Shared {
    config: Config,
    base_url: Url,
    client: Client,
    limiter: Arc<Limiter>,
    stats: Arc<Stats>,
    cpu: Semaphore,
    conflicts: Conflicts,
    abort: AtomicBool,
}

struct Payload {
    body: Bytes,
    raw_len: u64,
    /// `Content-Encoding` of `body`, if compressed.
    encoding: Option<&'static str>,
    /// Base64 big-endian CRC32C of `body`, as expected by `x-goog-hash`.
    crc32c: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    Put,
    List,
    Delete,
}

enum Outcome {
    Done(Bytes),
    /// A delete whose generation precondition failed: the object was replaced after listing.
    Changed,
    Retry {
        /// Status code or kind of transport error, for the retry statistics.
        cause: String,
        reason: String,
        after: Option<Duration>,
    },
    Fatal {
        reason: String,
        abort: bool,
    },
}

#[doc(hidden)]
pub async fn run(config: Config) -> Result<Summary> {
    validate_headers(&config)?;
    if config.delete_obsolete.is_some() && config.prefix.is_empty() {
        bail!("deleting obsolete objects needs a destination prefix, not a whole bucket");
    }
    let base_url = Url::parse(&config.endpoint)
        .with_context(|| format!("invalid endpoint {}", config.endpoint))?;
    let client = build_client(&config)?;

    let collecting = Instant::now();
    let files = collect_files(&config.source, config.order.needs_sizes())?;
    // Writes clustered in a narrow key range hit the bucket's rate limit; in
    // random order the same upload ran more than twice as fast, unthrottled.
    let files = order::arrange(files, config.order, &mut fastrand::Rng::new(), |file| {
        (&file.key, file.size)
    });
    if files.is_empty() {
        bail!("no files found in {}", config.source.display());
    }
    let expected: HashSet<String> = if config.delete_obsolete.is_some() {
        files.iter().map(|file| file.key.clone()).collect()
    } else {
        HashSet::new()
    };
    let collected_in = collecting.elapsed();

    let csv = config
        .stats_file
        .as_deref()
        .map(stats::create_csv)
        .transpose()?;
    let limiter = Limiter::new(config.concurrency, CUT_INTERVAL);
    let stats = Arc::new(Stats::new(files.len() as u64));
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());

    let (stop, stopped) = oneshot::channel();
    let reporter = tokio::spawn({
        let (stats, limiter) = (Arc::clone(&stats), Arc::clone(&limiter));
        let interval = config.stats_interval;
        async move { stats::report(stats, limiter, interval, csv, stopped).await }
    });

    let shared = Arc::new(Shared {
        config,
        base_url,
        client,
        limiter,
        stats,
        cpu: Semaphore::new(cpus),
        conflicts: Conflicts::new(CONFLICT_WINDOW),
        abort: AtomicBool::new(false),
    });

    let mut failures = Vec::new();
    let mut tasks = JoinSet::new();
    for Found { path, key, .. } in files {
        // Payloads are buffered before a permit is acquired, so bound them by the current limit.
        while tasks.len() >= shared.limiter.limit() * 2 {
            collect(&mut tasks, &mut failures).await;
        }
        if shared.abort.load(Ordering::Relaxed) {
            break;
        }
        let shared = Arc::clone(&shared);
        tasks.spawn(async move {
            let result = upload(&shared, &path, &key).await;
            if result.is_err() {
                shared.stats.failed();
            }
            result.with_context(|| key)
        });
    }
    while !tasks.is_empty() {
        collect(&mut tasks, &mut failures).await;
    }

    let _ = stop.send(());
    let mut summary = reporter.await?;
    summary.phases.collect = collected_in;

    if !failures.is_empty() {
        let shown = failures
            .iter()
            .take(MAX_REPORTED_FAILURES)
            .map(|error| format!("  {error:#}"))
            .collect::<Vec<_>>()
            .join("\n");
        bail!(
            "{} of {} uploads failed:\n{shown}\n\n{summary}",
            failures.len(),
            shared.stats.total_files
        );
    }
    if let Some(obsolete) = &shared.config.delete_obsolete {
        summary.deletion =
            Some(delete_obsolete(&shared, obsolete, &expected, &mut summary.phases).await?);
    }
    Ok(summary)
}

async fn collect(tasks: &mut JoinSet<Result<()>>, failures: &mut Vec<anyhow::Error>) {
    match tasks.join_next().await {
        Some(Ok(Ok(()))) | None => {}
        Some(Ok(Err(error))) => failures.push(error),
        Some(Err(error)) => failures.push(anyhow!(error)),
    }
}

fn validate_headers(config: &Config) -> Result<()> {
    if let Some(cache_control) = &config.cache_control {
        HeaderValue::from_str(cache_control)
            .with_context(|| format!("invalid --cache-control value {cache_control:?}"))?;
    }
    HeaderValue::from_str(&format!("Bearer {}", config.token.0))
        .context("access token is not a valid HTTP header value")?;
    Ok(())
}

fn build_client(config: &Config) -> Result<Client> {
    // One connection per request: multiplexing over HTTP/2 caused frequent
    // connection-level failures under load.
    Client::builder()
        .http1_only()
        .timeout(config.timeout)
        .connect_timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(config.concurrency.max)
        .build()
        .context("cannot build HTTP client")
}

struct Found {
    path: PathBuf,
    key: String,
    /// 0 unless sizes were asked for.
    size: u64,
}

fn collect_files(source: &Path, sizes: bool) -> Result<Vec<Found>> {
    if !source.is_dir() {
        bail!("{} is not a directory", source.display());
    }
    let mut files = Vec::new();
    for entry in WalkDir::new(source).follow_links(true) {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let relative = entry.path().strip_prefix(source)?;
        let key = relative
            .components()
            .map(|component| {
                component
                    .as_os_str()
                    .to_str()
                    .ok_or_else(|| anyhow!("non-UTF-8 path {}", entry.path().display()))
            })
            .collect::<Result<Vec<_>>>()?
            .join("/");
        let size = if sizes { entry.metadata()?.len() } else { 0 };
        files.push(Found {
            path: entry.into_path(),
            key,
            size,
        });
    }
    Ok(files)
}

fn object_url(base: &Url, bucket: &str, prefix: &str, key: &str) -> Result<Url> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
        .pop_if_empty()
        .push(bucket)
        .extend(prefix.split('/').filter(|segment| !segment.is_empty()))
        .extend(key.split('/'));
    Ok(url)
}

fn should_compress(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_none_or(|extension| !INCOMPRESSIBLE.contains(&extension.to_ascii_lowercase().as_str()))
}

fn prepare(path: &Path, compression: Compression, crc32c: bool) -> Result<Payload> {
    let raw = std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
    let raw_len = raw.len() as u64;
    let compression = if should_compress(path) {
        compression
    } else {
        Compression::None
    };
    let (body, encoding) = match compression {
        Compression::None => (raw, None),
        Compression::Gzip(level) => {
            let mut encoder = GzEncoder::new(
                Vec::with_capacity(raw.len() / 3),
                flate2::Compression::new(level),
            );
            encoder.write_all(&raw)?;
            (encoder.finish()?, Some("gzip"))
        }
        Compression::Zstd(level) => (zstd::bulk::compress(&raw, level)?, Some("zstd")),
    };
    Ok(Payload {
        crc32c: crc32c.then(|| checksum(&body)),
        body: body.into(),
        raw_len,
        encoding,
    })
}

fn checksum(body: &[u8]) -> String {
    STANDARD.encode(crc32c::crc32c(body).to_be_bytes())
}

async fn upload(shared: &Arc<Shared>, path: &Path, key: &str) -> Result<()> {
    let config = &shared.config;
    let payload = {
        let _cpu = shared.cpu.acquire().await?;
        let (path, compression, crc32c) = (path.to_owned(), config.compression, config.crc32c);
        tokio::task::spawn_blocking(move || prepare(&path, compression, crc32c)).await??
    };
    let url = object_url(&shared.base_url, &config.bucket, &config.prefix, key)?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    send(shared, Op::Put, key, || {
        let mut request = shared
            .client
            .put(url.clone())
            .bearer_auth(&config.token.0)
            .header(CONTENT_TYPE, content_type.as_ref())
            // hyper omits it for empty bodies, which Cloud Storage rejects with 411.
            .header(CONTENT_LENGTH, payload.body.len())
            .body(payload.body.clone());
        if let Some(encoding) = payload.encoding {
            request = request.header(CONTENT_ENCODING, encoding);
        }
        if let Some(crc32c) = &payload.crc32c {
            request = request.header("x-goog-hash", format!("crc32c={crc32c}"));
        }
        if let Some(cache_control) = &config.cache_control {
            request = request.header(CACHE_CONTROL, cache_control);
        }
        request
    })
    .await?;
    shared
        .stats
        .uploaded(payload.raw_len, payload.body.len() as u64);
    Ok(())
}

enum Sent {
    Done(Bytes),
    Changed,
}

/// Sends the request built by `build` until it is accepted, with the shared limiter and backoff.
async fn send(
    shared: &Arc<Shared>,
    op: Op,
    key: &str,
    build: impl Fn() -> RequestBuilder,
) -> Result<Sent> {
    let config = &shared.config;
    let mut last_reason = String::new();
    for attempt in 0..config.max_attempts {
        if shared.abort.load(Ordering::Relaxed) {
            bail!("aborted");
        }
        let (outcome, generation) = {
            let permit = shared.limiter.acquire().await;
            if op == Op::Put {
                shared.conflicts.started(key);
            }
            (
                classify(build().send().await, op).await,
                permit.generation(),
            )
        };
        match outcome {
            Outcome::Done(body) => {
                shared.limiter.on_success();
                return Ok(Sent::Done(body));
            }
            Outcome::Changed => {
                shared.limiter.on_success();
                return Ok(Sent::Changed);
            }
            Outcome::Fatal { reason, abort } => {
                if abort {
                    shared.abort.store(true, Ordering::Relaxed);
                }
                bail!(reason);
            }
            Outcome::Retry {
                mut cause,
                reason,
                after,
            } => {
                let conflict = cause == "409" && op == Op::Put;
                if conflict {
                    cause = format!("409 next to {}", shared.conflicts.neighbour(key));
                }
                // Losing a race to create the parent folder is not overload.
                if !conflict {
                    shared.limiter.on_backpressure(generation);
                }
                if attempt + 1 < config.max_attempts && shared.stats.retried(&cause) {
                    eprintln!("first retry caused by {cause}: {reason}");
                }
                last_reason = reason;
                if attempt + 1 < config.max_attempts {
                    let delay = backoff(config, attempt);
                    // A `Retry-After: 0` must not defeat the backoff.
                    tokio::time::sleep(after.map_or(delay, |after| after.max(delay))).await;
                }
            }
        }
    }
    bail!(
        "gave up after {} attempts: {last_reason}",
        config.max_attempts
    )
}

#[derive(Deserialize)]
struct Listing {
    #[serde(default)]
    items: Vec<Listed>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct Listed {
    name: String,
    generation: String,
}

/// Whether `key` is `keep` itself or lies below it, at a path segment boundary.
fn is_kept(key: &str, keep: &[&str]) -> bool {
    keep.iter().any(|kept| {
        key.strip_prefix(kept)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

async fn list_objects(shared: &Arc<Shared>, prefix: &str) -> Result<Vec<Listed>> {
    let config = &shared.config;
    let mut objects = Vec::new();
    let mut page_token: Option<String> = None;
    loop {
        let mut url = shared.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &config.bucket, "o"]);
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("prefix", prefix)
                .append_pair("fields", "items(name,generation),nextPageToken")
                .append_pair("maxResults", &LIST_PAGE_SIZE.to_string());
            if let Some(token) = &page_token {
                query.append_pair("pageToken", token);
            }
        }
        let request = || shared.client.get(url.clone()).bearer_auth(&config.token.0);
        let Sent::Done(body) = send(shared, Op::List, prefix, request)
            .await
            .context("cannot list objects")?
        else {
            unreachable!("listing sends no precondition");
        };
        let page: Listing = serde_json::from_slice(&body).context("cannot parse listing")?;
        objects.extend(page.items);
        page_token = page.next_page_token;
        if page_token.is_none() {
            return Ok(objects);
        }
    }
}

async fn delete_object(shared: &Arc<Shared>, name: &str, generation: &str) -> Result<Sent> {
    let config = &shared.config;
    let url = object_url(&shared.base_url, &config.bucket, "", name)?;
    send(shared, Op::Delete, name, || {
        shared
            .client
            .delete(url.clone())
            .bearer_auth(&config.token.0)
            // A replacement after listing must survive.
            .header("x-goog-if-generation-match", generation)
    })
    .await
}

/// Deletes the objects under the destination that `expected` (the uploaded keys) and `options.keep` do not cover.
async fn delete_obsolete(
    shared: &Arc<Shared>,
    options: &Obsolete,
    expected: &HashSet<String>,
    times: &mut PhaseTimes,
) -> Result<Deletion> {
    let prefix = format!("{}/", shared.config.prefix);
    let keep: Vec<&str> = options
        .keep
        .iter()
        .map(|kept| kept.trim_matches('/'))
        .filter(|kept| !kept.is_empty())
        .collect();

    let listing = Instant::now();
    let listed = list_objects(shared, &prefix).await?;
    times.list = listing.elapsed();
    let mut obsolete: Vec<Listed> = listed
        .into_iter()
        .filter(|object| {
            // Folder placeholders hold no content.
            !object.name.ends_with('/')
                && object.name.strip_prefix(&prefix).is_some_and(|key| {
                    !key.is_empty() && !expected.contains(key) && !is_kept(key, &keep)
                })
        })
        .collect();
    obsolete.sort_by(|a, b| a.name.cmp(&b.name));

    let mut deletion = Deletion {
        found: obsolete.len() as u64,
        dry_run: options.dry_run,
        ..Deletion::default()
    };
    let verb = if options.dry_run {
        "would delete"
    } else {
        "deleting"
    };
    eprintln!("{verb} {} obsolete objects under {prefix}", obsolete.len());
    for object in obsolete.iter().take(MAX_REPORTED_FAILURES) {
        eprintln!("  {}", object.name);
    }
    if obsolete.len() > MAX_REPORTED_FAILURES {
        eprintln!("  ... and {} more", obsolete.len() - MAX_REPORTED_FAILURES);
    }
    if options.dry_run {
        return Ok(deletion);
    }

    let deleting = Instant::now();
    let mut failures = Vec::new();
    let mut tasks = JoinSet::new();
    for object in obsolete {
        while tasks.len() >= shared.limiter.limit() * 2 {
            reap(&mut tasks, &mut deletion, &mut failures).await;
        }
        if shared.abort.load(Ordering::Relaxed) {
            break;
        }
        let shared = Arc::clone(shared);
        tasks.spawn(async move {
            delete_object(&shared, &object.name, &object.generation)
                .await
                .with_context(|| object.name)
        });
    }
    while !tasks.is_empty() {
        reap(&mut tasks, &mut deletion, &mut failures).await;
    }
    times.delete = deleting.elapsed();

    if !failures.is_empty() {
        let shown = failures
            .iter()
            .take(MAX_REPORTED_FAILURES)
            .map(|error| format!("  {error:#}"))
            .collect::<Vec<_>>()
            .join("\n");
        bail!(
            "{} of {} deletions failed:\n{shown}",
            failures.len(),
            deletion.found
        );
    }
    Ok(deletion)
}

async fn reap(
    tasks: &mut JoinSet<Result<Sent>>,
    deletion: &mut Deletion,
    failures: &mut Vec<anyhow::Error>,
) {
    match tasks.join_next().await {
        Some(Ok(Ok(Sent::Done(_)))) => deletion.deleted += 1,
        Some(Ok(Ok(Sent::Changed))) => deletion.changed += 1,
        Some(Ok(Err(error))) => failures.push(error),
        Some(Err(error)) => failures.push(anyhow!(error)),
        None => {}
    }
}

async fn classify(response: reqwest::Result<reqwest::Response>, op: Op) -> Outcome {
    let response = match response {
        Ok(response) => response,
        // Timeouts and resets are how an overloaded endpoint usually shows up.
        Err(error) => {
            if error.is_builder() {
                return Outcome::Fatal {
                    reason: error_chain(&error),
                    abort: true,
                };
            }
            let cause = if error.is_timeout() {
                "timeout"
            } else if error.is_connect() {
                "connect"
            } else {
                "transport"
            };
            return Outcome::Retry {
                cause: cause.to_owned(),
                reason: error_chain(&error),
                after: None,
            };
        }
    };
    let status = response.status();
    if status.is_success() {
        return match response.bytes().await {
            Ok(body) => Outcome::Done(body),
            Err(error) => Outcome::Retry {
                cause: "transport".to_owned(),
                reason: error_chain(&error),
                after: None,
            },
        };
    }
    let after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(|seconds: u64| Duration::from_secs(seconds).min(MAX_BACKOFF));
    let body = response.text().await.unwrap_or_default();
    let reason = format!("{status}: {}", body.chars().take(300).collect::<String>());
    match status {
        // Already gone, which is what a delete wants.
        StatusCode::NOT_FOUND if op == Op::Delete => Outcome::Done(Bytes::new()),
        StatusCode::PRECONDITION_FAILED if op == Op::Delete => Outcome::Changed,
        // Under load, Cloud Storage answers 412 although no precondition is sent, and
        // 409 FolderAlreadyExists when concurrent writes create the same parent folder.
        StatusCode::REQUEST_TIMEOUT
        | StatusCode::TOO_MANY_REQUESTS
        | StatusCode::PRECONDITION_FAILED
        | StatusCode::CONFLICT => Outcome::Retry {
            cause: status.as_u16().to_string(),
            reason,
            after,
        },
        status if status.is_server_error() => Outcome::Retry {
            cause: status.as_u16().to_string(),
            reason,
            after,
        },
        // A 404 on an object PUT or a listing means the bucket does not exist.
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => {
            Outcome::Fatal {
                reason,
                abort: true,
            }
        }
        _ => Outcome::Fatal {
            reason,
            abort: false,
        },
    }
}

/// reqwest's `Display` omits the underlying cause, which is the informative part.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        chain.push_str(": ");
        chain.push_str(&cause.to_string());
        source = cause.source();
    }
    chain
}

/// Exponential backoff with full jitter.
fn backoff(config: &Config, attempt: u32) -> Duration {
    let ceiling = config
        .backoff_base
        .saturating_mul(2_u32.saturating_pow(attempt))
        .min(MAX_BACKOFF);
    ceiling.mul_f64(fastrand::f64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_is_redacted_in_debug_output() {
        let debug = format!("{:?}", Token::from("ya29.secret"));
        assert_eq!(debug, "Token(<redacted>)");
    }

    #[test]
    fn checksum_is_base64_big_endian_crc32c() {
        let cases: [(&[u8], &str); 2] = [(b"", "AAAAAA=="), (b"123456789", "4waSgw==")];
        for (body, expected) in cases {
            assert_eq!(checksum(body), expected, "{body:?}");
        }
    }

    #[test]
    fn object_url_encodes_segments() {
        struct Case {
            name: &'static str,
            endpoint: &'static str,
            prefix: &'static str,
            key: &'static str,
            expected: &'static str,
        }
        let cases = [
            Case {
                name: "nested prefix",
                endpoint: "https://storage.googleapis.com",
                prefix: "deployments/1",
                key: "en-us/index.html",
                expected: "https://storage.googleapis.com/bucket/deployments/1/en-us/index.html",
            },
            Case {
                name: "empty prefix and trailing slash",
                endpoint: "http://localhost:4443/",
                prefix: "",
                key: "robots.txt",
                expected: "http://localhost:4443/bucket/robots.txt",
            },
            Case {
                name: "reserved characters",
                endpoint: "https://storage.googleapis.com",
                prefix: "fred/",
                key: "docs/a b/what?/#x.json",
                expected: "https://storage.googleapis.com/bucket/fred/docs/a%20b/what%3F/%23x.json",
            },
        ];
        for case in cases {
            let base = Url::parse(case.endpoint).unwrap();
            let url = object_url(&base, "bucket", case.prefix, case.key).unwrap();
            assert_eq!(url.as_str(), case.expected, "{}", case.name);
        }
    }

    #[test]
    fn keep_matches_whole_path_segments() {
        let cases = [
            ("static/a.js", true),
            ("static", true),
            ("static-old/a.js", false),
            ("en-us/static/a.js", false),
            ("other/a.js", false),
        ];
        for (key, expected) in cases {
            assert_eq!(is_kept(key, &["static"]), expected, "{key}");
        }
        assert!(!is_kept("static/a.js", &[]), "no kept prefixes");
    }

    #[test]
    fn compression_skips_compressed_formats() {
        let cases = [
            ("index.html", true),
            ("index.json", true),
            ("contributors.txt", true),
            ("no-extension", true),
            ("photo.PNG", false),
            ("font.woff2", false),
        ];
        for (path, expected) in cases {
            assert_eq!(should_compress(Path::new(path)), expected, "{path}");
        }
    }
}
