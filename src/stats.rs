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

/// Durations of the phases around the upload, which `UploadTotals::elapsed` excludes.
#[derive(Clone, Debug, Default)]
pub struct PhaseTimes {
    /// Walking the source and preparing the file list.
    pub collect: Duration,
    /// Listing the destination for `--delete-obsolete`, alongside the upload.
    pub list: Duration,
    /// Deleting the obsolete objects.
    pub delete: Duration,
}

/// The upload as counted when it ended.
#[derive(Debug)]
pub struct UploadTotals {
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
}

#[derive(Debug)]
pub struct Summary {
    pub upload: UploadTotals,
    pub deletion: Option<crate::Deletion>,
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

impl UploadTotals {
    fn new(stats: &Stats, limiter: &Limiter, sampler: &Sampler) -> Self {
        let total = stats.snapshot();
        let mut totals = Self {
            files: total.files,
            failed: stats.failed.load(Ordering::Relaxed),
            raw_bytes: total.raw_bytes,
            wire_bytes: total.wire_bytes,
            retries: stats.retries.load(Ordering::Relaxed),
            retry_causes: stats.retry_causes.lock().unwrap().clone(),
            limit_decreases: limiter.decreases(),
            final_limit: limiter.limit(),
            peak_files_per_s: sampler.peak_files_per_s,
            peak_wire_mb_per_s: sampler.peak_wire_mb_per_s,
            elapsed: sampler.start.elapsed(),
        };
        // Runs shorter than one interval never produce a sample.
        totals.peak_files_per_s = totals.peak_files_per_s.max(totals.files_per_s());
        totals.peak_wire_mb_per_s = totals.peak_wire_mb_per_s.max(totals.wire_mb_per_s());
        totals
    }

    fn per_second(&self, amount: f64) -> f64 {
        amount / self.elapsed.as_secs_f64().max(f64::EPSILON)
    }

    pub fn files_per_s(&self) -> f64 {
        self.per_second(self.files as f64)
    }

    pub fn wire_mb_per_s(&self) -> f64 {
        self.per_second(self.wire_bytes as f64 / MB)
    }

    pub fn raw_mb_per_s(&self) -> f64 {
        self.per_second(self.raw_bytes as f64 / MB)
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let upload = &self.upload;
        writeln!(
            f,
            "Uploaded {} files ({} failed) in {:.1}s",
            upload.files,
            upload.failed,
            upload.elapsed.as_secs_f64()
        )?;
        writeln!(
            f,
            "  average: {:.0} files/s, {:.2} MB/s on the wire ({:.2} MB/s uncompressed)",
            upload.files_per_s(),
            upload.wire_mb_per_s(),
            upload.raw_mb_per_s()
        )?;
        writeln!(
            f,
            "  peak:    {:.0} files/s, {:.2} MB/s on the wire",
            upload.peak_files_per_s, upload.peak_wire_mb_per_s
        )?;
        writeln!(
            f,
            "  scan:    {:.1}s collecting files, not included above",
            self.phases.collect.as_secs_f64()
        )?;
        writeln!(
            f,
            "  total:   {:.1} MB on the wire, {:.1} MB uncompressed",
            upload.wire_bytes as f64 / MB,
            upload.raw_bytes as f64 / MB
        )?;
        write!(
            f,
            "  retries: {}, concurrency decreases: {}, final concurrency limit: {}",
            upload.retries, upload.limit_decreases, upload.final_limit
        )?;
        if !upload.retry_causes.is_empty() {
            let causes = upload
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

type CsvColumn = (&'static str, fn(&Sample) -> String);

/// Name and value of each CSV column, so that header and rows cannot diverge.
const CSV_COLUMNS: &[CsvColumn] = &[
    ("elapsed_s", |s| format!("{:.1}", s.elapsed_s)),
    ("files", |s| s.files.to_string()),
    ("files_per_s", |s| format!("{:.1}", s.files_per_s)),
    ("wire_mb_per_s", |s| format!("{:.3}", s.wire_mb_per_s)),
    ("raw_mb_per_s", |s| format!("{:.3}", s.raw_mb_per_s)),
    ("concurrency_limit", |s| s.limit.to_string()),
    ("in_flight", |s| s.in_flight.to_string()),
    ("retries", |s| s.retries.to_string()),
    ("limit_decreases", |s| s.decreases.to_string()),
    ("failed", |s| s.failed.to_string()),
];

fn csv_header() -> String {
    CSV_COLUMNS
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(",")
}

/// Creates the CSV file and writes its header.
pub fn create_csv(path: &Path) -> Result<BufWriter<File>> {
    let file = File::create(path)
        .with_context(|| format!("cannot create stats file {}", path.display()))?;
    let mut csv = BufWriter::new(file);
    writeln!(csv, "{}", csv_header())
        .with_context(|| format!("cannot write stats file {}", path.display()))?;
    Ok(csv)
}

/// Throughput over one reporting window, with the counters at its end.
struct Sample {
    elapsed_s: f64,
    files: u64,
    total_files: u64,
    files_per_s: f64,
    wire_mb_per_s: f64,
    raw_mb_per_s: f64,
    limit: usize,
    in_flight: usize,
    retries: u64,
    decreases: u64,
    failed: u64,
}

impl Sample {
    fn csv_row(&self) -> String {
        CSV_COLUMNS
            .iter()
            .map(|(_, value)| value(self))
            .collect::<Vec<_>>()
            .join(",")
    }
}

impl std::fmt::Display for Sample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{:6.0}s] {}/{} files | {:5.0} files/s | {:6.2} MB/s wire ({:6.2} MB/s raw) | in flight {}/{} | retries {} | decreases {} | failed {}",
            self.elapsed_s,
            self.files,
            self.total_files,
            self.files_per_s,
            self.wire_mb_per_s,
            self.raw_mb_per_s,
            self.in_flight,
            self.limit,
            self.retries,
            self.decreases,
            self.failed
        )
    }
}

/// Turns the counters into one `Sample` per window and tracks the peak rates.
struct Sampler {
    start: Instant,
    previous: Snapshot,
    previous_at: Instant,
    peak_files_per_s: f64,
    peak_wire_mb_per_s: f64,
}

impl Sampler {
    fn new(start: Instant) -> Self {
        Self {
            start,
            previous: Snapshot::default(),
            previous_at: start,
            peak_files_per_s: 0.0,
            peak_wire_mb_per_s: 0.0,
        }
    }

    /// Time since the last sample.
    fn window(&self, now: Instant) -> Duration {
        now.duration_since(self.previous_at)
    }

    fn sample(&mut self, stats: &Stats, limiter: &Limiter, now: Instant) -> Sample {
        let current = stats.snapshot();
        let window = self.window(now).as_secs_f64();
        let files_per_s = (current.files - self.previous.files) as f64 / window;
        let wire_mb_per_s = (current.wire_bytes - self.previous.wire_bytes) as f64 / MB / window;
        let raw_mb_per_s = (current.raw_bytes - self.previous.raw_bytes) as f64 / MB / window;
        self.peak_files_per_s = self.peak_files_per_s.max(files_per_s);
        self.peak_wire_mb_per_s = self.peak_wire_mb_per_s.max(wire_mb_per_s);
        self.previous = current;
        self.previous_at = now;
        Sample {
            elapsed_s: now.duration_since(self.start).as_secs_f64(),
            files: current.files,
            total_files: stats.total_files,
            files_per_s,
            wire_mb_per_s,
            raw_mb_per_s,
            limit: limiter.limit(),
            in_flight: limiter.in_flight(),
            retries: stats.retries.load(Ordering::Relaxed),
            decreases: limiter.decreases(),
            failed: stats.failed.load(Ordering::Relaxed),
        }
    }
}

/// CSV output that reports a write error once and then stops, without failing the run.
struct CsvLog(Option<BufWriter<File>>);

impl CsvLog {
    fn write(&mut self, sample: &Sample) {
        if let Some(writer) = &mut self.0
            && let Err(error) = writeln!(writer, "{}", sample.csv_row())
        {
            eprintln!("warning: cannot write stats file, stopping CSV output: {error}");
            self.0 = None;
        }
    }

    fn finish(self) {
        if let Some(mut writer) = self.0
            && let Err(error) = writer.flush()
        {
            eprintln!("warning: cannot write stats file: {error}");
        }
    }
}

/// Prints (and optionally writes as CSV) one throughput sample per interval until stopped.
pub async fn report(
    stats: Arc<Stats>,
    limiter: Arc<Limiter>,
    interval: Duration,
    csv: Option<BufWriter<File>>,
    mut stop: oneshot::Receiver<()>,
) -> UploadTotals {
    let mut sampler = Sampler::new(Instant::now());
    let mut csv = CsvLog(csv);
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await;

    loop {
        let stopping = tokio::select! {
            _ = ticker.tick() => false,
            _ = &mut stop => true,
        };
        let now = Instant::now();
        // A final partial window is too short to give a meaningful rate.
        if !stopping || sampler.window(now) >= interval / 2 {
            let sample = sampler.sample(&stats, &limiter, now);
            println!("{sample}");
            csv.write(&sample);
        }
        if stopping {
            break;
        }
    }
    csv.finish();
    UploadTotals::new(&stats, &limiter, &sampler)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Deletion;

    fn summary(deletion: Option<Deletion>) -> Summary {
        Summary {
            upload: UploadTotals {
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
            },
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

    fn sample() -> Sample {
        Sample {
            elapsed_s: 12.34,
            files: 500,
            total_files: 1000,
            files_per_s: 41.66,
            wire_mb_per_s: 1.2345,
            raw_mb_per_s: 4.5,
            limit: 64,
            in_flight: 60,
            retries: 3,
            decreases: 1,
            failed: 2,
        }
    }

    #[test]
    fn csv_row_matches_header() {
        assert_eq!(
            csv_header(),
            "elapsed_s,files,files_per_s,wire_mb_per_s,raw_mb_per_s,concurrency_limit,in_flight,retries,limit_decreases,failed"
        );
        assert_eq!(sample().csv_row(), "12.3,500,41.7,1.234,4.500,64,60,3,1,2");
    }

    #[test]
    fn csv_log_stops_after_write_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        // Read-only, and unbuffered so the write reaches the file immediately.
        let writer = BufWriter::with_capacity(0, File::open(file.path()).unwrap());
        let mut csv = CsvLog(Some(writer));
        csv.write(&sample());
        assert!(csv.0.is_none());
    }

    #[test]
    fn csv_log_writes_rows_and_flushes_on_finish() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stats.csv");
        let mut csv = CsvLog(Some(create_csv(&path).unwrap()));
        csv.write(&sample());
        csv.finish();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text, format!("{}\n{}\n", csv_header(), sample().csv_row()));
    }

    #[test]
    fn csv_log_finish_tolerates_flush_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        // The buffered row only reaches the read-only file on flush.
        let mut csv = CsvLog(Some(BufWriter::new(File::open(file.path()).unwrap())));
        csv.write(&sample());
        assert!(csv.0.is_some());
        csv.finish();
    }
}
