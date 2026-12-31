use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Serialize, Serializer};
use tokio::sync::oneshot;

use crate::limiter::Limiter;

const MB: f64 = 1_000_000.0;

#[derive(Default)]
pub struct Stats {
    /// Files times targets.
    pub total_files: u64,
    files: AtomicU64,
    raw_bytes: AtomicU64,
    wire_bytes: AtomicU64,
    retries: AtomicU64,
    retry_causes: Mutex<BTreeMap<String, u64>>,
    failed: AtomicU64,
    unchanged: AtomicU64,
    /// Settled deletions of objects and folders, failed or not.
    pub(crate) deletions: AtomicU64,
    pub(crate) failed_deletions: AtomicU64,
    /// Listing requests sent, which are billed per request.
    pub(crate) listings: AtomicU64,
}

#[derive(Clone, Copy, Default)]
struct Snapshot {
    files: u64,
    unchanged: u64,
    raw_bytes: u64,
    wire_bytes: u64,
}

/// Durations of the phases around the upload, which `UploadTotals::elapsed` excludes.
#[derive(Clone, Debug, Default)]
pub struct PhaseTimes {
    /// Walking the source and preparing the file list.
    pub collect: Duration,
    /// Listing the destination for unmatched objects, alongside the upload, or before it with `skip_unchanged`.
    pub list: Duration,
    /// Deleting the unmatched objects.
    pub delete: Duration,
}

/// The upload as counted when it ended.
#[derive(Debug, Default)]
pub struct UploadTotals {
    pub files: u64,
    pub failed: u64,
    /// Skipped because the destination already holds the same object.
    pub unchanged: u64,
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
    /// Nothing was uploaded or deleted; `upload.files` counts what would be uploaded.
    pub dry_run: bool,
    /// The number of targets; the counts above add up over all of them.
    pub targets: usize,
}

/// The concurrency of every target, added up.
#[derive(Clone, Copy, Default)]
pub(crate) struct Concurrency {
    pub(crate) limit: usize,
    pub(crate) in_flight: usize,
    pub(crate) decreases: u64,
}

impl Concurrency {
    pub(crate) fn of(limiters: &[Arc<Limiter>]) -> Self {
        limiters.iter().fold(Self::default(), |sum, limiter| Self {
            limit: sum.limit + limiter.limit(),
            in_flight: sum.in_flight + limiter.in_flight(),
            decreases: sum.decreases + limiter.decreases(),
        })
    }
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

    pub fn unchanged(&self) {
        self.unchanged.fetch_add(1, Ordering::Relaxed);
    }

    /// The number of retries, and how many each cause caused.
    pub(crate) fn retry_totals(&self) -> (u64, BTreeMap<String, u64>) {
        (
            self.retries.load(Ordering::Relaxed),
            self.retry_causes.lock().unwrap().clone(),
        )
    }

    pub fn deleted(&self, succeeded: bool) {
        self.deletions.fetch_add(1, Ordering::Relaxed);
        if !succeeded {
            self.failed_deletions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            files: self.files.load(Ordering::Relaxed),
            unchanged: self.unchanged.load(Ordering::Relaxed),
            raw_bytes: self.raw_bytes.load(Ordering::Relaxed),
            wire_bytes: self.wire_bytes.load(Ordering::Relaxed),
        }
    }
}

impl UploadTotals {
    fn new(stats: &Stats, limiters: &[Arc<Limiter>], sampler: &Sampler) -> Self {
        let total = stats.snapshot();
        let concurrency = Concurrency::of(limiters);
        let mut totals = Self {
            files: total.files,
            failed: stats.failed.load(Ordering::Relaxed),
            unchanged: stats.unchanged.load(Ordering::Relaxed),
            raw_bytes: total.raw_bytes,
            wire_bytes: total.wire_bytes,
            retries: stats.retries.load(Ordering::Relaxed),
            retry_causes: stats.retry_causes.lock().unwrap().clone(),
            limit_decreases: concurrency.decreases,
            final_limit: concurrency.limit,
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

fn write_unchanged(f: &mut std::fmt::Formatter<'_>, upload: &UploadTotals) -> std::fmt::Result {
    if upload.unchanged > 0 {
        write!(
            f,
            "\n  unchanged: {} files already in the destination",
            upload.unchanged
        )?;
    }
    Ok(())
}

pub(crate) fn write_retries(
    f: &mut std::fmt::Formatter<'_>,
    retries: u64,
    decreases: u64,
    final_limit: usize,
    causes: &BTreeMap<String, u64>,
) -> std::fmt::Result {
    write!(
        f,
        "  retries: {retries}, concurrency decreases: {decreases}, final concurrency limit: {final_limit}"
    )?;
    if !causes.is_empty() {
        let causes = causes
            .iter()
            .map(|(cause, count)| format!("{cause} x{count}"))
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "\n  retry causes: {causes}")?;
    }
    Ok(())
}

impl Summary {
    /// Empty for one target.
    fn to_targets(&self) -> String {
        match self.targets {
            0 | 1 => String::new(),
            targets => format!(" to {targets} destinations"),
        }
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let upload = &self.upload;
        let to_targets = self.to_targets();
        if self.dry_run {
            write!(
                f,
                "Would upload {} files{to_targets} (dry run)\n  scan:    {:.1}s collecting files",
                upload.files,
                self.phases.collect.as_secs_f64()
            )?;
            write_unchanged(f, upload)?;
            if let Some(deletion) = &self.deletion {
                write!(
                    f,
                    "\n  unmatched: {} found in {:.1}s of listing, none deleted (dry run)",
                    deletion.found,
                    self.phases.list.as_secs_f64()
                )?;
            }
            return Ok(());
        }
        let failed = match upload.failed {
            0 => String::new(),
            n => format!(" ({n} failed)"),
        };
        writeln!(
            f,
            "Uploaded {} files{to_targets}{failed} in {:.1}s",
            upload.files,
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
        write_retries(
            f,
            upload.retries,
            upload.limit_decreases,
            upload.final_limit,
            &upload.retry_causes,
        )?;
        write_unchanged(f, upload)?;
        if let Some(deletion) = &self.deletion {
            write!(
                f,
                "\n  unmatched: {} found in {:.1}s of listing, {} deleted in {:.1}s, {} replaced since listing",
                deletion.found,
                self.phases.list.as_secs_f64(),
                deletion.deleted,
                self.phases.delete.as_secs_f64(),
                deletion.changed
            )?;
        }
        Ok(())
    }
}

/// Throughput over one reporting window, with the counters at its end.
#[derive(Serialize)]
struct Sample {
    #[serde(serialize_with = "one_decimal")]
    elapsed_s: f64,
    files: u64,
    /// Uploaded and unchanged files, which reaches `total_files` when done.
    #[serde(skip)]
    done: u64,
    #[serde(skip)]
    total_files: u64,
    #[serde(serialize_with = "one_decimal")]
    files_per_s: f64,
    #[serde(serialize_with = "three_decimals")]
    wire_mb_per_s: f64,
    #[serde(serialize_with = "three_decimals")]
    raw_mb_per_s: f64,
    #[serde(rename = "concurrency_limit")]
    limit: usize,
    in_flight: usize,
    retries: u64,
    #[serde(rename = "limit_decreases")]
    decreases: u64,
    failed: u64,
}

#[derive(Serialize)]
struct SummaryRecord<'a> {
    files: u64,
    failed: u64,
    unchanged: u64,
    targets: usize,
    raw_bytes: u64,
    wire_bytes: u64,
    retries: u64,
    retry_causes: &'a BTreeMap<String, u64>,
    limit_decreases: u64,
    final_concurrency_limit: usize,
    #[serde(serialize_with = "one_decimal")]
    peak_files_per_s: f64,
    #[serde(serialize_with = "three_decimals")]
    peak_wire_mb_per_s: f64,
    #[serde(serialize_with = "three_decimals")]
    elapsed_s: f64,
    #[serde(serialize_with = "three_decimals")]
    collected_in_s: f64,
    #[serde(flatten)]
    deletion: Option<DeletionRecord>,
}

/// The unmatched-object totals, present only when deleting was requested.
#[derive(Serialize)]
struct DeletionRecord {
    unmatched_found: u64,
    unmatched_deleted: u64,
    unmatched_replaced: u64,
    #[serde(serialize_with = "three_decimals")]
    list_s: f64,
    #[serde(serialize_with = "three_decimals")]
    delete_s: f64,
}

impl<'a> From<&'a Summary> for SummaryRecord<'a> {
    fn from(summary: &'a Summary) -> Self {
        let upload = &summary.upload;
        Self {
            files: upload.files,
            failed: upload.failed,
            unchanged: upload.unchanged,
            targets: summary.targets,
            raw_bytes: upload.raw_bytes,
            wire_bytes: upload.wire_bytes,
            retries: upload.retries,
            retry_causes: &upload.retry_causes,
            limit_decreases: upload.limit_decreases,
            final_concurrency_limit: upload.final_limit,
            peak_files_per_s: upload.peak_files_per_s,
            peak_wire_mb_per_s: upload.peak_wire_mb_per_s,
            elapsed_s: upload.elapsed.as_secs_f64(),
            collected_in_s: summary.phases.collect.as_secs_f64(),
            deletion: summary.deletion.as_ref().map(|deletion| DeletionRecord {
                unmatched_found: deletion.found,
                unmatched_deleted: deletion.deleted,
                unmatched_replaced: deletion.changed,
                list_s: summary.phases.list.as_secs_f64(),
                delete_s: summary.phases.delete.as_secs_f64(),
            }),
        }
    }
}

/// One line of the stats file.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Line<'a> {
    Sample(&'a Sample),
    Summary(SummaryRecord<'a>),
}

fn rounded<S: Serializer>(value: f64, decimals: usize, serializer: S) -> Result<S::Ok, S::Error> {
    // Formatting rounds the exact decimal value, like the `{:.N}` the plain-text output uses.
    let text = format!("{value:.decimals$}");
    serializer.serialize_f64(text.parse().unwrap_or(value))
}

fn one_decimal<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    rounded(*value, 1, serializer)
}

fn three_decimals<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    rounded(*value, 3, serializer)
}

impl std::fmt::Display for Sample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{:6.0}s] {}/{} files | {:5.0} files/s | {:6.2} MB/s wire ({:6.2} MB/s raw) | in flight {}/{} | retries {} | decreases {} | failed {}",
            self.elapsed_s,
            self.done,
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

    fn sample(&mut self, stats: &Stats, limiters: &[Arc<Limiter>], now: Instant) -> Sample {
        let current = stats.snapshot();
        let concurrency = Concurrency::of(limiters);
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
            done: current.files + current.unchanged,
            total_files: stats.total_files,
            files_per_s,
            wire_mb_per_s,
            raw_mb_per_s,
            limit: concurrency.limit,
            in_flight: concurrency.in_flight,
            retries: stats.retries.load(Ordering::Relaxed),
            decreases: concurrency.decreases,
            failed: stats.failed.load(Ordering::Relaxed),
        }
    }
}

/// JSON Lines output that reports a write error once and then stops, without failing the run.
pub struct StatsLog(Option<BufWriter<File>>);

impl StatsLog {
    /// Creates the file, so that an unwritable path fails before the upload starts.
    pub fn create(path: Option<&Path>) -> Result<Self> {
        let writer = path
            .map(|path| {
                File::create(path)
                    .map(BufWriter::new)
                    .with_context(|| format!("cannot create stats file {}", path.display()))
            })
            .transpose()?;
        Ok(Self(writer))
    }

    fn write_sample(&mut self, sample: &Sample) {
        self.write(&Line::Sample(sample));
    }

    pub(crate) fn write_summary(&mut self, summary: &Summary) {
        self.write(&Line::Summary(summary.into()));
    }

    fn write(&mut self, line: &Line) {
        if let Some(writer) = &mut self.0
            && let Err(error) = write_line(writer, line)
        {
            eprintln!("warning: cannot write stats file, stopping stats output: {error}");
            self.0 = None;
        }
    }

    pub(crate) fn finish(self) {
        if let Some(mut writer) = self.0
            && let Err(error) = writer.flush()
        {
            eprintln!("warning: cannot write stats file: {error}");
        }
    }
}

fn write_line(writer: &mut impl Write, line: &Line) -> std::io::Result<()> {
    serde_json::to_writer(&mut *writer, line)?;
    writer.write_all(b"\n")
}

/// Prints one throughput sample per interval until stopped, and writes the samples to `log`, which it returns to write the summary once the deletion is done.
pub async fn report(
    stats: Arc<Stats>,
    limiters: Vec<Arc<Limiter>>,
    interval: Duration,
    mut log: StatsLog,
    mut stop: oneshot::Receiver<()>,
) -> (UploadTotals, StatsLog) {
    let mut sampler = Sampler::new(Instant::now());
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
            let sample = sampler.sample(&stats, &limiters, now);
            println!("{sample}");
            log.write_sample(&sample);
        }
        if stopping {
            break;
        }
    }
    (UploadTotals::new(&stats, &limiters, &sampler), log)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Deletion;

    fn summary_with(files: u64, failed: u64) -> Summary {
        Summary {
            upload: UploadTotals {
                files,
                failed,
                unchanged: 0,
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
            deletion: None,
            phases: PhaseTimes {
                collect: Duration::from_millis(2500),
                list: Duration::from_millis(61_200),
                delete: Duration::from_millis(4_300),
            },
            dry_run: false,
            targets: 1,
        }
    }

    #[test]
    fn summary_first_line_mentions_failures_only_when_present() {
        struct Case {
            name: &'static str,
            files: u64,
            failed: u64,
            expected: &'static str,
        }
        let cases = [
            Case {
                name: "none failed",
                files: 2,
                failed: 0,
                expected: "Uploaded 2 files in 2.0s",
            },
            Case {
                name: "some failed",
                files: 18,
                failed: 2,
                expected: "Uploaded 18 files (2 failed) in 2.0s",
            },
        ];
        for case in cases {
            let text = summary_with(case.files, case.failed).to_string();
            assert_eq!(text.lines().next(), Some(case.expected), "{}", case.name);
        }
    }

    #[test]
    fn summary_names_the_destinations_only_if_there_are_several() {
        struct Case {
            targets: usize,
            dry_run: bool,
            expected: &'static str,
        }
        let cases = [
            Case {
                targets: 1,
                dry_run: false,
                expected: "Uploaded 10 files in 2.0s",
            },
            Case {
                targets: 3,
                dry_run: false,
                expected: "Uploaded 10 files to 3 destinations in 2.0s",
            },
            Case {
                targets: 1,
                dry_run: true,
                expected: "Would upload 10 files (dry run)",
            },
            Case {
                targets: 3,
                dry_run: true,
                expected: "Would upload 10 files to 3 destinations (dry run)",
            },
        ];
        for case in cases {
            let mut summary = summary_with(10, 0);
            summary.dry_run = case.dry_run;
            summary.targets = case.targets;
            let text = summary.to_string();
            assert!(
                text.starts_with(case.expected),
                "{} targets: {text}",
                case.targets
            );
        }
    }

    #[test]
    fn summary_reports_phase_durations() {
        struct Case {
            name: &'static str,
            deletion: Option<Deletion>,
            dry_run: bool,
            expected: &'static [&'static str],
            absent: &'static [&'static str],
        }
        let found = Deletion {
            found: 7,
            deleted: 6,
            changed: 1,
        };
        let cases = [
            Case {
                name: "upload only",
                deletion: None,
                dry_run: false,
                expected: &["Uploaded 10 files", "scan:    2.5s collecting files"],
                absent: &["unmatched", "dry run"],
            },
            Case {
                name: "deleted",
                deletion: Some(found.clone()),
                dry_run: false,
                expected: &[
                    "scan:    2.5s collecting files",
                    "unmatched: 7 found in 61.2s of listing, 6 deleted in 4.3s, 1 replaced since listing",
                ],
                absent: &["dry run"],
            },
            Case {
                name: "dry run",
                deletion: None,
                dry_run: true,
                expected: &[
                    "Would upload 10 files (dry run)",
                    "scan:    2.5s collecting files",
                ],
                absent: &["Uploaded", "unmatched"],
            },
            Case {
                name: "dry run with deletion",
                deletion: Some(found),
                dry_run: true,
                expected: &[
                    "Would upload 10 files (dry run)",
                    "unmatched: 7 found in 61.2s of listing, none deleted (dry run)",
                ],
                absent: &["Uploaded", "deleted in"],
            },
        ];
        for case in cases {
            let mut summary = summary_with(10, 0);
            summary.deletion = case.deletion;
            summary.dry_run = case.dry_run;
            let text = summary.to_string();
            for expected in case.expected {
                assert!(text.contains(expected), "{}: {text}", case.name);
            }
            for absent in case.absent {
                assert!(!text.contains(absent), "{}: {text}", case.name);
            }
        }
    }

    #[test]
    fn summary_line_carries_the_unmatched_totals() {
        let mut summary = summary_with(1, 0);
        summary.deletion = Some(Deletion {
            found: 7,
            deleted: 6,
            changed: 1,
        });

        let value = serde_json::to_value(Line::Summary((&summary).into())).unwrap();
        assert_eq!(value["unmatched_found"], 7);
        assert_eq!(value["unmatched_deleted"], 6);
        assert_eq!(value["unmatched_replaced"], 1);
        assert_eq!(value["list_s"], 61.2);
        assert_eq!(value["delete_s"], 4.3);
    }

    #[test]
    fn summary_reports_unchanged_files_only_when_there_are_any() {
        struct Case {
            name: &'static str,
            unchanged: u64,
            dry_run: bool,
            expected: &'static str,
        }
        let cases = [
            Case {
                name: "uploaded",
                unchanged: 4,
                dry_run: false,
                expected: "\n  unchanged: 4 files already in the destination",
            },
            Case {
                name: "dry run",
                unchanged: 4,
                dry_run: true,
                expected: "\n  unchanged: 4 files already in the destination",
            },
            Case {
                name: "none uploaded",
                unchanged: 0,
                dry_run: false,
                expected: "",
            },
            Case {
                name: "none in dry run",
                unchanged: 0,
                dry_run: true,
                expected: "",
            },
        ];
        for case in cases {
            let mut summary = summary_with(10, 0);
            summary.dry_run = case.dry_run;
            summary.upload.unchanged = case.unchanged;
            let text = summary.to_string();
            assert_eq!(
                text.contains("unchanged"),
                case.unchanged > 0,
                "{}: {text}",
                case.name
            );
            assert!(text.contains(case.expected), "{}: {text}", case.name);
        }
    }

    fn sample() -> Sample {
        Sample {
            elapsed_s: 12.34,
            files: 500,
            done: 500,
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
    fn sample_line_has_type_then_fields() {
        let mut out = Vec::new();
        write_line(&mut out, &Line::Sample(&sample())).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.starts_with(r#"{"type":"sample","elapsed_s":12.3,"files":500,"#),
            "{text}"
        );
        assert!(text.ends_with("}\n"), "{text}");
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "type": "sample",
                "elapsed_s": 12.3,
                "files": 500,
                "files_per_s": 41.7,
                "wire_mb_per_s": 1.234,
                "raw_mb_per_s": 4.5,
                "concurrency_limit": 64,
                "in_flight": 60,
                "retries": 3,
                "limit_decreases": 1,
                "failed": 2,
            })
        );
    }

    #[test]
    fn summary_line_carries_the_totals() {
        let mut summary = summary_with(18, 2);
        summary.upload.raw_bytes = 3_000_000;
        summary.upload.wire_bytes = 1_234_567;
        summary.upload.retries = 5;
        summary.upload.retry_causes =
            BTreeMap::from([("429".to_owned(), 4), ("503".to_owned(), 1)]);
        summary.upload.limit_decreases = 2;
        summary.upload.peak_files_per_s = 12.345;
        summary.upload.peak_wire_mb_per_s = 0.6789;

        let mut out = Vec::new();
        write_line(&mut out, &Line::Summary((&summary).into())).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "type": "summary",
                "files": 18,
                "failed": 2,
                "unchanged": 0,
                "targets": 1,
                "raw_bytes": 3_000_000,
                "wire_bytes": 1_234_567,
                "retries": 5,
                "retry_causes": { "429": 4, "503": 1 },
                "limit_decreases": 2,
                "final_concurrency_limit": 8,
                "peak_files_per_s": 12.3,
                "peak_wire_mb_per_s": 0.679,
                "elapsed_s": 2.0,
                "collected_in_s": 2.5,
            })
        );
    }

    #[test]
    fn log_stops_after_write_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        // Read-only, and unbuffered so the write reaches the file immediately.
        let writer = BufWriter::with_capacity(0, File::open(file.path()).unwrap());
        let mut log = StatsLog(Some(writer));
        log.write_sample(&sample());
        assert!(log.0.is_none());
    }

    #[test]
    fn log_writes_lines_and_flushes_on_finish() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stats.jsonl");
        let mut log = StatsLog::create(Some(&path)).unwrap();
        log.write_sample(&sample());
        log.write_summary(&summary_with(500, 2));
        log.finish();

        let text = std::fs::read_to_string(&path).unwrap();
        let types: Vec<String> = text
            .lines()
            .map(|line| {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                value["type"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(types, ["sample", "summary"]);
    }

    #[test]
    fn log_finish_tolerates_flush_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        // The buffered line only reaches the read-only file on flush.
        let mut log = StatsLog(Some(BufWriter::new(File::open(file.path()).unwrap())));
        log.write_sample(&sample());
        assert!(log.0.is_some());
        log.finish();
    }
}
