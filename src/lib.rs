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
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use tokio::sync::Semaphore;

#[doc(hidden)]
pub use config::{Compression, Config, DEFAULT_ENDPOINT, Obsolete, Prefix, Scope, Token};
#[doc(hidden)]
pub use obsolete::Deletion;

use conflicts::Conflicts;
use files::{Found, collect_files};
use limiter::Limiter;
use obsolete::delete_obsolete;
use order::Order;
use request::{Remote, Shared};
use stats::{PhaseTimes, Stats, Summary};
use upload::upload_all;

const CUT_INTERVAL: Duration = Duration::from_secs(3);
const CONFLICT_WINDOW: Duration = Duration::from_secs(2);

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
        conflicts: Conflicts::new(CONFLICT_WINDOW),
        abort: AtomicBool::new(false),
    });

    let upload = upload_all(&shared, files, csv, phases.collect).await?;
    let deletion = match shared.config.delete_obsolete() {
        Some((prefix, obsolete)) => {
            Some(delete_obsolete(&shared, prefix, obsolete, &expected, &mut phases).await?)
        }
        None => None,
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
