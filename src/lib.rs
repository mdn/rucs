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
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use tokio::sync::Semaphore;

#[doc(hidden)]
pub use backoff::DEFAULT_BACKOFF_BASE;
pub use config::{Compression, Config, DEFAULT_ENDPOINT, Obsolete, Prefix, Scope, Token};
#[doc(hidden)]
pub use obsolete::Deletion;

use files::{Found, collect_files};
use limiter::Limiter;
use obsolete::{delete_listed, list_obsolete};
use order::Order;
use request::{Remote, Shared};
use stats::{PhaseTimes, Stats, Summary};
use upload::upload_all;

const CUT_INTERVAL: Duration = Duration::from_secs(3);

#[doc(hidden)]
pub async fn run(config: Config) -> Result<Summary> {
    let remote = Remote::new(&config)?;

    let collecting = Instant::now();
    let (source, order) = (config.source.clone(), config.order);
    let files = tokio::task::spawn_blocking(move || arranged_files(&source, order)).await??;
    let expected: HashSet<String> = if config.delete_obsolete().is_some() {
        files.iter().map(|file| file.key.clone()).collect()
    } else {
        HashSet::new()
    };
    let mut phases = PhaseTimes {
        collect: collecting.elapsed(),
        ..PhaseTimes::default()
    };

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
        remote,
        cpu: Semaphore::new(cpus),
        abort: AtomicBool::new(false),
    });

    // Uploaded keys are expected, so listing alongside the upload cannot catch them.
    let listing = async {
        let (prefix, obsolete) = shared.config.delete_obsolete()?;
        let listing = Instant::now();
        let listed = list_obsolete(&shared, prefix, obsolete, &expected).await;
        Some((listed, listing.elapsed()))
    };
    let (uploaded, listed) = tokio::join!(upload_all(&shared, files, csv), listing);
    let (upload, finished) = uploaded?;
    if let Err(error) = finished {
        let summary = Summary {
            upload,
            deletion: None,
            phases,
        };
        return Err(anyhow!("{error}\n\n{summary}"));
    }
    let deletion = match (listed, shared.config.delete_obsolete()) {
        (Some((listed, list_time)), Some((prefix, obsolete))) => {
            phases.list = list_time;
            Some(delete_listed(&shared, prefix, obsolete, listed?, &mut phases).await?)
        }
        _ => None,
    };
    Ok(Summary {
        upload,
        deletion,
        phases,
    })
}

/// Walks `source` synchronously, so call it off the async runtime.
fn arranged_files(source: &Path, order: Order) -> Result<Vec<Found>> {
    let files = collect_files(source, order.needs_sizes())?;
    if files.is_empty() {
        bail!("no files found in {}", source.display());
    }
    // Writes clustered in a narrow key range hit the bucket's rate limit; in
    // random order the same upload ran more than twice as fast, unthrottled.
    Ok(order::arrange(
        files,
        order,
        &mut fastrand::Rng::new(),
        |file| (&file.key, file.size),
    ))
}
