//! `rucs` is a command-line tool that uploads a directory to Google Cloud Storage.
//!
//! This library only backs the `rucs` binary and its tests. It is not a supported
//! API and changes without notice between releases; see the
//! [README](https://github.com/mdn/rucs#readme) for the command-line interface.

mod config;
#[doc(hidden)]
pub mod conflicts;
mod files;
#[doc(hidden)]
pub mod limiter;
mod obsolete;
#[doc(hidden)]
pub mod order;
mod payload;
mod request;
#[doc(hidden)]
pub mod stats;

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use reqwest::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Url};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;

#[doc(hidden)]
pub use config::{Compression, Config, DEFAULT_ENDPOINT, Obsolete, Token};
#[doc(hidden)]
pub use obsolete::Deletion;

use conflicts::Conflicts;
use files::{Found, collect_files};
use limiter::Limiter;
use obsolete::delete_obsolete;
use payload::prepare;
use request::{Op, Shared, object_url, send};
use stats::{Stats, Summary};

const CUT_INTERVAL: Duration = Duration::from_secs(3);
const CONFLICT_WINDOW: Duration = Duration::from_secs(2);
pub(crate) const MAX_REPORTED_FAILURES: usize = 20;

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
