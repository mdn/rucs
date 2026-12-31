//! `rucs` is a command-line tool that uploads a directory to Google Cloud Storage, and deletes prefixes.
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
mod remove;
mod request;
#[doc(hidden)]
pub mod stats;
mod tasks;
mod unmatched;
mod upload;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

#[doc(hidden)]
pub use backoff::DEFAULT_BACKOFF_BASE;
pub use config::{
    Compression, Config, DEFAULT_ENDPOINT, DeleteUnmatched, Prefix, Source, Target, Token,
};
#[doc(hidden)]
pub use remove::{Removal, remove};
#[doc(hidden)]
pub use unmatched::Deletion;

use files::{Found, collect_files, named_files};
use limiter::Limiter;
use order::Order;
use request::{Remote, Shared, object_url};
use stats::{PhaseTimes, Stats, StatsLog, Summary, UploadTotals};
use unmatched::{Destination, delete_unmatched, list_destination, report_unmatched};
use upload::upload_all;

const CUT_INTERVAL: Duration = Duration::from_secs(3);

#[doc(hidden)]
pub async fn run(config: Config) -> Result<Summary> {
    let remote = Remote::new(&config)?;

    let collecting = Instant::now();
    let (source, order) = (config.source.clone(), config.order);
    let files = tokio::task::spawn_blocking(move || arranged_files(&source, order)).await??;
    let mut phases = PhaseTimes {
        collect: collecting.elapsed(),
        ..PhaseTimes::default()
    };

    for target in &config.targets {
        for file in &files {
            object_url(&remote.base_url, &target.bucket, &target.prefix, &file.key)
                .with_context(|| format!("cannot upload {} to {target}", file.path.display()))?;
        }
    }

    let stats_log = StatsLog::create(config.stats_file.as_deref().filter(|_| !config.dry_run))?;
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let targets = config.targets.len();
    let shared = Arc::new(Shared {
        limiters: (0..targets)
            .map(|_| Limiter::new(config.concurrency, CUT_INTERVAL))
            .collect(),
        stats: Arc::new(Stats::new((files.len() * targets) as u64)),
        config,
        remote,
        cpu: Semaphore::new(cpus),
        abort: AtomicBool::new(false),
    });

    let deleting: Vec<usize> = (0..targets)
        .filter(|&target| shared.target(target).delete_unmatched.is_some())
        .collect();
    let skip_unchanged = shared.config.skip_unchanged;
    let expected: Arc<HashSet<String>> = Arc::new(if skip_unchanged || !deleting.is_empty() {
        files.iter().map(|file| file.key.clone()).collect()
    } else {
        HashSet::new()
    });

    // The upload compares against the listings, so they have to come first.
    let up_front = if skip_unchanged {
        let listings = list_all(&shared, &expected, |_| true).await;
        for (target, listing) in listings.iter().enumerate() {
            if let Some((Err(error), _)) = listing {
                match shared.label(target) {
                    Some(target) => eprintln!(
                        "warning: listing {target} failed, uploading every file there: {error:#}"
                    ),
                    None => eprintln!("warning: listing failed, uploading every file: {error:#}"),
                }
            }
        }
        phases.list = longest(&listings);
        Some(listings)
    } else {
        None
    };
    let existing = match &up_front {
        Some(listings) => listings
            .iter()
            .map(|listing| listing.as_ref()?.0.as_ref().ok().cloned())
            .collect(),
        None => vec![None; targets],
    };
    // Uploaded keys are expected, so it's safe to list while we upload
    let alongside = async {
        match skip_unchanged {
            false if !deleting.is_empty() => {
                Some(list_all(&shared, &expected, |target| deleting.contains(&target)).await)
            }
            _ => None,
        }
    };
    let dry_run = shared.config.dry_run;
    let (upload, mut stats_log, alongside) = if dry_run && !skip_unchanged {
        let upload = UploadTotals {
            files: shared.stats.total_files,
            ..UploadTotals::default()
        };
        (upload, stats_log, alongside.await)
    } else {
        let (uploaded, alongside) =
            tokio::join!(upload_all(&shared, files, stats_log, existing), alongside);
        let (upload, mut stats_log, finished) = uploaded?;
        // Nothing is deleted anywhere unless every target received every file.
        if let Err(error) = finished {
            let summary = Summary {
                upload,
                deletion: None,
                phases,
                dry_run,
                targets,
            };
            stats_log.write_summary(&summary);
            stats_log.finish();
            return Err(anyhow!("{error}\n\n{summary}"));
        }
        (upload, stats_log, alongside)
    };
    let mut summary = Summary {
        upload,
        deletion: None,
        phases,
        dry_run,
        targets,
    };
    let Some(mut listings) = up_front.or(alongside).filter(|_| !deleting.is_empty()) else {
        stats_log.write_summary(&summary);
        stats_log.finish();
        return Ok(summary);
    };
    summary.phases.list = longest(&listings);
    let delete_started_at = Instant::now();
    let mut deletions = JoinSet::new();
    for &target in &deleting {
        // Every target that deletes was listed, up front or alongside.
        let (listed, _) = listings[target].take().expect("listed");
        let (shared, expected) = (Arc::clone(&shared), Arc::clone(&expected));
        deletions.spawn(async move {
            let options = shared.target(target).delete_unmatched.as_ref().unwrap();
            let deletion = match listed {
                Ok(listed) => {
                    let unmatched = listed.unmatched(&shared, target, options, &expected);
                    if dry_run {
                        Ok(report_unmatched(&shared, target, &unmatched))
                    } else {
                        delete_unmatched(&shared, target, unmatched).await
                    }
                }
                Err(error) => Err(error),
            };
            match shared.label(target) {
                Some(label) => deletion.context(label),
                None => deletion,
            }
        });
    }
    let mut total = Deletion::default();
    let mut failures = Vec::new();
    while let Some(joined) = deletions.join_next().await {
        match joined {
            Ok(Ok(deletion)) => total += deletion,
            Ok(Err(error)) => failures.push(format!("{error:#}")),
            Err(error) => failures.push(error.to_string()),
        }
    }
    summary.phases.delete = delete_started_at.elapsed();
    if !failures.is_empty() {
        // The upload succeeded, so its totals are still worth reporting.
        stats_log.write_summary(&summary);
        stats_log.finish();
        return Err(anyhow!("{}\n\n{summary}", failures.join("\n")));
    }
    summary.deletion = Some(total);
    stats_log.write_summary(&summary);
    stats_log.finish();
    Ok(summary)
}

type Listing = (Result<Arc<Destination>>, Duration);

/// Lists the `wanted` targets concurrently; by target, `None` for those not wanted.
async fn list_all(
    shared: &Arc<Shared>,
    expected: &Arc<HashSet<String>>,
    wanted: impl Fn(usize) -> bool,
) -> Vec<Option<Listing>> {
    let handles: Vec<_> = (0..shared.config.targets.len())
        .map(|target| {
            wanted(target).then(|| {
                let (shared, expected) = (Arc::clone(shared), Arc::clone(expected));
                tokio::spawn(async move {
                    let listing = Instant::now();
                    let listed = list_destination(&shared, target, &expected)
                        .await
                        .map(Arc::new);
                    (listed, listing.elapsed())
                })
            })
        })
        .collect();
    let mut listings = Vec::with_capacity(handles.len());
    for handle in handles {
        listings.push(match handle {
            Some(handle) => Some(
                handle
                    .await
                    .unwrap_or_else(|error| (Err(anyhow!(error)), Duration::ZERO)),
            ),
            None => None,
        });
    }
    listings
}

/// The listings ran concurrently, so the phase took as long as the slowest.
fn longest(listings: &[Option<Listing>]) -> Duration {
    listings
        .iter()
        .flatten()
        .map(|(_, time)| *time)
        .max()
        .unwrap_or_default()
}

/// This reads `source` synchronously, so call it off the async runtime.
fn arranged_files(source: &Source, order: Order) -> Result<Vec<Found>> {
    let files = match source {
        Source::Directory(directory) => {
            let files = collect_files(directory, order.needs_sizes())?;
            if files.is_empty() {
                bail!("no files found in {}", directory.display());
            }
            files
        }
        Source::Files(files) => named_files(files)?,
    };
    // Writes clustered in a narrow key range hit the bucket's rate limit.
    Ok(order::arrange(
        files,
        order,
        &mut fastrand::Rng::new(),
        |file| (&file.key, file.size),
    ))
}
