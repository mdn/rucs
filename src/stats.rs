use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::sync::oneshot;

use crate::limiter::Limiter;

const MB: f64 = 1_000_000.0;

#[derive(Default)]
pub struct Stats {
    pub total_files: u64,
    files: AtomicU64,
    raw_bytes: AtomicU64,
    wire_bytes: AtomicU64,
    retries: AtomicU64,
    retry_causes: Mutex<BTreeMap<String, u64>>,
    failed: AtomicU64,
}

#[derive(Clone, Copy, Default)]
struct Snapshot {
    files: u64,
    raw_bytes: u64,
    wire_bytes: u64,
}

/// Durations of the phases around the upload, which `Summary::elapsed` excludes.
#[derive(Clone, Debug, Default)]
pub struct PhaseTimes {
    /// Walking the source and preparing the file list.
    pub collect: Duration,
    /// Listing the destination for `--delete-obsolete`.
    pub list: Duration,
    /// Deleting the obsolete objects.
    pub delete: Duration,
}

#[derive(Debug)]
pub struct Summary {
    pub files: u64,
    pub failed: u64,
    pub raw_bytes: u64,
    pub wire_bytes: u64,
    pub retries: u64,
    pub retry_causes: BTreeMap<String, u64>,
    pub limit_decreases: u64,
    pub final_limit: usize,
    pub peak_files_per_s: f64,
    pub peak_wire_mb_per_s: f64,
    pub elapsed: Duration,
    /// Set by `run` after the obsolete objects were handled.
    pub deletion: Option<crate::Deletion>,
    /// Set by `run`.
    pub phases: PhaseTimes,
}

impl Stats {
    pub fn new(total_files: u64) -> Self {
        Self {
            total_files,
            ..Default::default()
        }
    }

    pub fn uploaded(&self, raw_bytes: u64, wire_bytes: u64) {
        self.files.fetch_add(1, Ordering::Relaxed);
        self.raw_bytes.fetch_add(raw_bytes, Ordering::Relaxed);
        self.wire_bytes.fetch_add(wire_bytes, Ordering::Relaxed);
    }

    /// Returns whether this is the first retry with this cause.
    pub fn retried(&self, cause: &str) -> bool {
        self.retries.fetch_add(1, Ordering::Relaxed);
        let mut causes = self.retry_causes.lock().unwrap();
        let count = causes.entry(cause.to_owned()).or_default();
        *count += 1;
        *count == 1
    }

    pub fn failed(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            files: self.files.load(Ordering::Relaxed),
            raw_bytes: self.raw_bytes.load(Ordering::Relaxed),
            wire_bytes: self.wire_bytes.load(Ordering::Relaxed),
        }
    }
}

impl Summary {
    pub fn files_per_s(&self) -> f64 {
        self.files as f64 / self.elapsed.as_secs_f64().max(f64::EPSILON)
    }

    pub fn wire_mb_per_s(&self) -> f64 {
        self.wire_bytes as f64 / MB / self.elapsed.as_secs_f64().max(f64::EPSILON)
    }

    pub fn raw_mb_per_s(&self) -> f64 {
        self.raw_bytes as f64 / MB / self.elapsed.as_secs_f64().max(f64::EPSILON)
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "Uploaded {} files ({} failed) in {:.1}s",
            self.files,
            self.failed,
            self.elapsed.as_secs_f64()
        )?;
        writeln!(
            f,
            "  average: {:.0} files/s, {:.2} MB/s on the wire ({:.2} MB/s uncompressed)",
            self.files_per_s(),
            self.wire_mb_per_s(),
            self.raw_mb_per_s()
        )?;
        writeln!(
            f,
            "  peak:    {:.0} files/s, {:.2} MB/s on the wire",
            self.peak_files_per_s, self.peak_wire_mb_per_s
        )?;
        writeln!(
            f,
            "  scan:    {:.1}s collecting files, not included above",
            self.phases.collect.as_secs_f64()
        )?;
        writeln!(
            f,
            "  total:   {:.1} MB on the wire, {:.1} MB uncompressed",
            self.wire_bytes as f64 / MB,
            self.raw_bytes as f64 / MB
        )?;
        write!(
            f,
            "  retries: {}, concurrency decreases: {}, final concurrency limit: {}",
            self.retries, self.limit_decreases, self.final_limit
        )?;
        if !self.retry_causes.is_empty() {
            let causes = self
                .retry_causes
                .iter()
                .map(|(cause, count)| format!("{cause} x{count}"))
                .collect::<Vec<_>>()
                .join(", ");
            write!(f, "\n  retry causes: {causes}")?;
        }
        if let Some(deletion) = &self.deletion {
            if deletion.dry_run {
                write!(
                    f,
                    "\n  obsolete: {} found in {:.1}s of listing, none deleted (dry run)",
                    deletion.found,
                    self.phases.list.as_secs_f64()
                )?;
            } else {
                write!(
                    f,
                    "\n  obsolete: {} found in {:.1}s of listing, {} deleted in {:.1}s, {} replaced since listing",
                    deletion.found,
                    self.phases.list.as_secs_f64(),
                    deletion.deleted,
                    self.phases.delete.as_secs_f64(),
                    deletion.changed
                )?;
            }
        }
        Ok(())
    }
}

/// Creates the CSV file and writes its header.
pub fn create_csv(path: &Path) -> Result<BufWriter<File>> {
    let file = File::create(path)
        .with_context(|| format!("cannot create stats file {}", path.display()))?;
    let mut csv = BufWriter::new(file);
    writeln!(
        csv,
        "elapsed_s,files,files_per_s,wire_mb_per_s,raw_mb_per_s,concurrency_limit,in_flight,retries,limit_decreases,failed"
    )
    .with_context(|| format!("cannot write stats file {}", path.display()))?;
    Ok(csv)
}

/// Prints (and optionally writes as CSV) one throughput sample per interval until stopped.
/// A CSV write error is reported once and stops the CSV output without failing the run.
pub async fn report(
    stats: Arc<Stats>,
    limiter: Arc<Limiter>,
    interval: Duration,
    mut csv: Option<BufWriter<File>>,
    mut stop: oneshot::Receiver<()>,
) -> Summary {
    let start = Instant::now();
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await;

    let mut previous = Snapshot::default();
    let mut previous_at = start;
    let mut peak_files_per_s = 0.0_f64;
    let mut peak_wire_mb_per_s = 0.0_f64;

    loop {
        let stopping = tokio::select! {
            _ = ticker.tick() => false,
            _ = &mut stop => true,
        };
        let now = Instant::now();
        let current = stats.snapshot();
        let window = now.duration_since(previous_at).as_secs_f64();
        // A final partial window is too short to give a meaningful rate.
        if !stopping || window >= interval.as_secs_f64() / 2.0 {
            let files_per_s = (current.files - previous.files) as f64 / window;
            let wire_mb_per_s = (current.wire_bytes - previous.wire_bytes) as f64 / MB / window;
            let raw_mb_per_s = (current.raw_bytes - previous.raw_bytes) as f64 / MB / window;
            peak_files_per_s = peak_files_per_s.max(files_per_s);
            peak_wire_mb_per_s = peak_wire_mb_per_s.max(wire_mb_per_s);

            let elapsed = now.duration_since(start).as_secs_f64();
            let retries = stats.retries.load(Ordering::Relaxed);
            let failed = stats.failed.load(Ordering::Relaxed);
            println!(
                "[{elapsed:6.0}s] {}/{} files | {files_per_s:5.0} files/s | {wire_mb_per_s:6.2} MB/s wire ({raw_mb_per_s:6.2} MB/s raw) | in flight {}/{} | retries {retries} | decreases {} | failed {failed}",
                current.files,
                stats.total_files,
                limiter.in_flight(),
                limiter.limit(),
                limiter.decreases(),
            );
            if let Some(writer) = csv.as_mut()
                && let Err(error) = writeln!(
                    writer,
                    "{elapsed:.1},{},{files_per_s:.1},{wire_mb_per_s:.3},{raw_mb_per_s:.3},{},{},{retries},{},{failed}",
                    current.files,
                    limiter.limit(),
                    limiter.in_flight(),
                    limiter.decreases(),
                )
            {
                eprintln!("warning: cannot write stats file, stopping CSV output: {error}");
                csv = None;
            }
        }
        previous = current;
        previous_at = now;
        if stopping {
            break;
        }
    }

    if let Some(mut writer) = csv
        && let Err(error) = writer.flush()
    {
        eprintln!("warning: cannot write stats file: {error}");
    }

    let total = stats.snapshot();
    let mut summary = Summary {
        files: total.files,
        failed: stats.failed.load(Ordering::Relaxed),
        raw_bytes: total.raw_bytes,
        wire_bytes: total.wire_bytes,
        retries: stats.retries.load(Ordering::Relaxed),
        retry_causes: stats.retry_causes.lock().unwrap().clone(),
        limit_decreases: limiter.decreases(),
        final_limit: limiter.limit(),
        peak_files_per_s,
        peak_wire_mb_per_s,
        elapsed: start.elapsed(),
        deletion: None,
        phases: PhaseTimes::default(),
    };
    // Runs shorter than one interval never produce a sample.
    summary.peak_files_per_s = summary.peak_files_per_s.max(summary.files_per_s());
    summary.peak_wire_mb_per_s = summary.peak_wire_mb_per_s.max(summary.wire_mb_per_s());
    summary
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Deletion;

    fn summary(deletion: Option<Deletion>) -> Summary {
        Summary {
            files: 10,
            failed: 0,
            raw_bytes: 0,
            wire_bytes: 0,
            retries: 0,
            retry_causes: BTreeMap::new(),
            limit_decreases: 0,
            final_limit: 8,
            peak_files_per_s: 0.0,
            peak_wire_mb_per_s: 0.0,
            elapsed: Duration::from_secs(2),
            deletion,
            phases: PhaseTimes {
                collect: Duration::from_millis(2500),
                list: Duration::from_millis(61_200),
                delete: Duration::from_millis(4_300),
            },
        }
    }

    #[test]
    fn summary_reports_phase_durations() {
        struct Case {
            name: &'static str,
            deletion: Option<Deletion>,
            expected: &'static [&'static str],
            absent: &'static [&'static str],
        }
        let found = |dry_run| Deletion {
            found: 7,
            deleted: 6,
            changed: 1,
            dry_run,
        };
        let cases = [
            Case {
                name: "upload only",
                deletion: None,
                expected: &["scan:    2.5s collecting files"],
                absent: &["obsolete"],
            },
            Case {
                name: "deleted",
                deletion: Some(found(false)),
                expected: &[
                    "scan:    2.5s collecting files",
                    "obsolete: 7 found in 61.2s of listing, 6 deleted in 4.3s, 1 replaced since listing",
                ],
                absent: &["dry run"],
            },
            Case {
                name: "dry run",
                deletion: Some(found(true)),
                expected: &["obsolete: 7 found in 61.2s of listing, none deleted (dry run)"],
                absent: &["deleted in"],
            },
        ];
        for case in cases {
            let text = summary(case.deletion).to_string();
            for expected in case.expected {
                assert!(text.contains(expected), "{}: {text}", case.name);
            }
            for absent in case.absent {
                assert!(!text.contains(absent), "{}: {text}", case.name);
            }
        }
    }
}
