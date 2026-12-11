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
mod unmatched;
mod upload;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::Semaphore;

#[doc(hidden)]
pub use backoff::DEFAULT_BACKOFF_BASE;
pub use config::{Compression, Config, DEFAULT_ENDPOINT, DeleteUnmatched, Prefix, Source, Token};
#[doc(hidden)]
pub use unmatched::Deletion;

use files::{Found, collect_files, named_files};
use limiter::Limiter;
use order::Order;
use request::{Remote, Shared, object_url};
use stats::{PhaseTimes, Stats, StatsLog, Summary, UploadTotals};
use unmatched::{delete_unmatched, list_destination, report_unmatched};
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

    for file in &files {
        object_url(&remote.base_url, &config.bucket, &config.prefix, &file.key)
            .with_context(|| format!("cannot upload {}", file.path.display()))?;
    }

    let stats_log = StatsLog::create(config.stats_file.as_deref().filter(|_| !config.dry_run))?;
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let shared = Arc::new(Shared {
        limiter: Limiter::new(config.concurrency, CUT_INTERVAL),
        stats: Arc::new(Stats::new(files.len() as u64)),
        config,
        remote,
        cpu: Semaphore::new(cpus),
        abort: AtomicBool::new(false),
    });

    let delete = shared.config.delete_unmatched.as_ref();
    let skip_unchanged = shared.config.skip_unchanged;
    let expected: HashSet<String> = if skip_unchanged || delete.is_some() {
        files.iter().map(|file| file.key.clone()).collect()
    } else {
        HashSet::new()
    };
    let list = || async {
        let list_started_at = Instant::now();
        let listed = list_destination(&shared, &expected).await.map(Arc::new);
        (listed, list_started_at.elapsed())
    };

    // The upload compares against the listing, so it has to come first.
    let up_front = if skip_unchanged {
        let (listed, time) = list().await;
        if let Err(error) = &listed {
            eprintln!("warning: listing failed, uploading every file: {error:#}");
        }
        phases.list = time;
        Some((listed, time))
    } else {
        None
    };
    let existing = up_front
        .as_ref()
        .and_then(|(listed, _)| listed.as_ref().ok().cloned());
    // Uploaded keys are expected, so it's safe to list while we upload
    let alongside = async {
        match delete {
            Some(_) if !skip_unchanged => Some(list().await),
            _ => None,
        }
    };
    let dry_run = shared.config.dry_run;
    let (upload, mut stats_log, alongside) = if dry_run && !skip_unchanged {
        let upload = UploadTotals {
            files: files.len() as u64,
            ..UploadTotals::default()
        };
        (upload, stats_log, alongside.await)
    } else {
        let (uploaded, alongside) =
            tokio::join!(upload_all(&shared, files, stats_log, existing), alongside);
        let (upload, mut stats_log, finished) = uploaded?;
        if let Err(error) = finished {
            let summary = Summary {
                upload,
                deletion: None,
                phases,
                dry_run,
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
    };
    if let (Some((listed, list_time)), Some(options)) = (up_front.or(alongside), delete) {
        summary.phases.list = list_time;
        let prefix = &shared.config.prefix;
        let delete_started_at = Instant::now();
        let deletion = match listed {
            Ok(listed) => {
                let unmatched = listed.unmatched(&shared, options, &expected);
                if dry_run {
                    Ok(report_unmatched(prefix, &unmatched))
                } else {
                    delete_unmatched(&shared, prefix, unmatched).await
                }
            }
            Err(error) => Err(error),
        };
        summary.phases.delete = delete_started_at.elapsed();
        match deletion {
            Ok(deletion) => summary.deletion = Some(deletion),
            Err(error) => {
                // The upload succeeded, so its totals are still worth reporting.
                stats_log.write_summary(&summary);
                stats_log.finish();
                return Err(anyhow!("{error:#}\n\n{summary}"));
            }
        }
    }
    stats_log.write_summary(&summary);
    stats_log.finish();
    Ok(summary)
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
