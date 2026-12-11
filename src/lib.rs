//! `rucs` is a command-line tool that uploads a directory to Google Cloud Storage.
//!
//! This library only backs the `rucs` binary and its tests. It is not a supported
//! API and changes without notice between releases; see the
//! [README](https://github.com/mdn/rucs#readme) for the command-line interface.

mod backoff;
mod config;
mod files;
#[doc(hidden)]
pub mod limiter;
#[doc(hidden)]
pub mod order;
mod payload;
mod request;
#[doc(hidden)]
pub mod stats;
mod tasks;
mod upload;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::Semaphore;

#[doc(hidden)]
pub use backoff::DEFAULT_BACKOFF_BASE;
pub use config::{Compression, Config, DEFAULT_ENDPOINT, Prefix, Token};

use files::{Found, collect_files};
use limiter::Limiter;
use order::Order;
use request::{Remote, Shared, object_url};
use stats::{Stats, StatsLog, Summary};
use upload::upload_all;

const CUT_INTERVAL: Duration = Duration::from_secs(3);

#[doc(hidden)]
pub async fn run(config: Config) -> Result<Summary> {
    let remote = Remote::new(&config)?;

    let collecting = Instant::now();
    let (source, order) = (config.source.clone(), config.order);
    let files = tokio::task::spawn_blocking(move || arranged_files(&source, order)).await??;
    let collected_in = collecting.elapsed();

    for file in &files {
        object_url(&remote.base_url, &config.bucket, &config.prefix, &file.key)
            .with_context(|| format!("cannot upload {}", file.path.display()))?;
    }

    let stats_log = StatsLog::create(config.stats_file.as_deref())?;
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let shared = Arc::new(Shared {
        limiter: Limiter::new(config.concurrency, CUT_INTERVAL),
        stats: Arc::new(Stats::new(files.len() as u64)),
        config,
        remote,
        cpu: Semaphore::new(cpus),
        abort: AtomicBool::new(false),
    });

    let (summary, finished) = upload_all(&shared, files, stats_log, collected_in).await?;
    match finished {
        Ok(()) => Ok(summary),
        Err(error) => Err(anyhow!("{error}\n\n{summary}")),
    }
}

/// This walks `source` synchronously, so call it off the async runtime.
fn arranged_files(source: &Path, order: Order) -> Result<Vec<Found>> {
    let files = collect_files(source, order.needs_sizes())?;
    if files.is_empty() {
        bail!("no files found in {}", source.display());
    }
    // Writes clustered in a narrow key range hit the bucket's rate limit.
    Ok(order::arrange(
        files,
        order,
        &mut fastrand::Rng::new(),
        |file| (&file.key, file.size),
    ))
}
