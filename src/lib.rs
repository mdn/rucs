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
mod tasks;
mod upload;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use reqwest::header::HeaderValue;
use reqwest::{Client, Url};
use tokio::sync::Semaphore;

#[doc(hidden)]
pub use config::{Compression, Config, DEFAULT_ENDPOINT, Obsolete, Token};
#[doc(hidden)]
pub use obsolete::Deletion;

use conflicts::Conflicts;
use files::{Found, collect_files};
use limiter::Limiter;
use obsolete::delete_obsolete;
use request::Shared;
use stats::{Stats, Summary};
use upload::upload_all;

const CUT_INTERVAL: Duration = Duration::from_secs(3);
const CONFLICT_WINDOW: Duration = Duration::from_secs(2);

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
    let files = arranged_files(&config)?;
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
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let shared = Arc::new(Shared {
        limiter: Limiter::new(config.concurrency, CUT_INTERVAL),
        stats: Arc::new(Stats::new(files.len() as u64)),
        config,
        base_url,
        client,
        cpu: Semaphore::new(cpus),
        conflicts: Conflicts::new(CONFLICT_WINDOW),
        abort: AtomicBool::new(false),
    });

    let mut summary = upload_all(&shared, files, csv, collected_in).await?;
    if let Some(obsolete) = &shared.config.delete_obsolete {
        summary.deletion =
            Some(delete_obsolete(&shared, obsolete, &expected, &mut summary.phases).await?);
    }
    Ok(summary)
}

fn arranged_files(config: &Config) -> Result<Vec<Found>> {
    let files = collect_files(&config.source, config.order.needs_sizes())?;
    if files.is_empty() {
        bail!("no files found in {}", config.source.display());
    }
    // Writes clustered in a narrow key range hit the bucket's rate limit; in
    // random order the same upload ran more than twice as fast, unthrottled.
    Ok(order::arrange(
        files,
        config.order,
        &mut fastrand::Rng::new(),
        |file| (&file.key, file.size),
    ))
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
