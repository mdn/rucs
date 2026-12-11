use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::builder::RangedU64ValueParser;
use clap::{Args, Parser, Subcommand};
use rucs::limiter::Bounds;
use rucs::order::Order;
use rucs::{
    Compression, Config, DEFAULT_BACKOFF_BASE, DEFAULT_ENDPOINT, DeleteUnmatched, Prefix, run,
};

/// Rust Uploader for Cloud Storage.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Upload a directory to Cloud Storage, like `gcloud storage rsync`.
    Rsync(Rsync),
}

#[derive(Args)]
struct Rsync {
    /// Upload subdirectories too. Required: a non-recursive upload is not supported.
    #[arg(short, long, required = true)]
    recursive: bool,

    /// Directory to upload.
    source: PathBuf,

    /// Destination, as `gs://<bucket>[/<prefix>]`.
    destination: String,

    /// OAuth access token; falls back to `gcloud auth print-access-token`.
    #[arg(long, env = "GCS_ACCESS_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// `Cache-Control` value for every object.
    #[arg(long)]
    cache_control: Option<String>,

    /// Store compressible files with zstd at this level (1-22).
    #[arg(long, value_parser = clap::value_parser!(i32).range(1..=22))]
    zstd_level: Option<i32>,

    /// Store compressible files with gzip at this level (1-9).
    #[arg(long, conflicts_with = "zstd_level", value_parser = clap::value_parser!(u32).range(1..=9))]
    gzip_level: Option<u32>,

    /// Do not send the CRC32C of each object for Cloud Storage to verify.
    #[arg(long)]
    no_crc32c: bool,

    /// Initial number of concurrent requests.
    #[arg(long, default_value_t = 128, value_parser = positive_usize())]
    concurrency: usize,

    /// Lower bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 8, value_parser = positive_usize())]
    min_concurrency: usize,

    /// Upper bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 2048, value_parser = positive_usize())]
    max_concurrency: usize,

    /// Upload sequence: `*seed` write one file per folder first, `spread` spaces the files of a folder evenly.
    #[arg(long, value_enum, default_value_t)]
    order: Order,

    /// Attempts per object before giving up.
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..))]
    max_attempts: u32,

    /// Per-request timeout in seconds.
    #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
    timeout: u64,

    /// Seconds between throughput samples.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    stats_interval: u64,

    /// Write the throughput samples and a final summary to this JSON Lines file.
    #[arg(long)]
    stats_file: Option<PathBuf>,

    /// After a fully successful upload, delete the objects at the destination that were not uploaded.
    #[arg(long)]
    delete_unmatched_destination_objects: bool,

    /// With --delete-unmatched-destination-objects: never delete objects under this prefix, relative to the destination (repeatable).
    #[arg(
        long,
        value_name = "PREFIX",
        requires = "delete_unmatched_destination_objects",
        value_parser = keep_prefix
    )]
    keep_unmatched: Vec<Prefix>,

    /// Upload and delete nothing; report what would be uploaded and deleted.
    #[arg(long)]
    dry_run: bool,

    /// List the destination first, and skip files whose object has the same size, CRC32C, Content-Encoding, Content-Type and Cache-Control.
    #[arg(long)]
    skip_unchanged: bool,

    /// Cloud Storage endpoint (XML and JSON API).
    #[arg(long, default_value = DEFAULT_ENDPOINT)]
    endpoint: String,
}

fn positive_usize() -> RangedU64ValueParser<usize> {
    RangedU64ValueParser::new().range(1..)
}

fn keep_prefix(value: &str) -> Result<Prefix> {
    Prefix::new(value.strip_suffix('/').unwrap_or(value))
}

/// Splits `gs://<bucket>[/<prefix>]`; no prefix means the whole bucket.
fn parse_destination(destination: &str) -> Result<(String, Option<Prefix>)> {
    let Some(rest) = destination.strip_prefix("gs://") else {
        bail!("destination must start with gs://");
    };
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        bail!("destination has no bucket");
    }
    let prefix = match prefix {
        "" => None,
        prefix => Some(
            Prefix::new(prefix.strip_suffix('/').unwrap_or(prefix))
                .context("invalid destination")?,
        ),
    };
    Ok((bucket.to_owned(), prefix))
}

/// Files are stored as they are unless a level is given, like `gcloud storage rsync`.
fn compression(rsync: &Rsync) -> Compression {
    match (rsync.zstd_level, rsync.gzip_level) {
        (Some(level), _) => Compression::Zstd(level),
        (None, Some(level)) => Compression::Gzip(level),
        (None, None) => Compression::None,
    }
}

async fn gcloud_token() -> Result<String> {
    // The Windows SDK ships a batch file, which is only found with its extension.
    let gcloud = if cfg!(windows) {
        "gcloud.cmd"
    } else {
        "gcloud"
    };
    let output = tokio::process::Command::new(gcloud)
        .args(["auth", "print-access-token"])
        .output()
        .await
        .context("GCS_ACCESS_TOKEN is not set and gcloud could not be run")?;
    if !output.status.success() {
        bail!(
            "gcloud auth print-access-token failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let token = String::from_utf8(output.stdout)?.trim().to_owned();
    if token.is_empty() {
        bail!("gcloud auth print-access-token printed an empty token");
    }
    Ok(token)
}

impl Rsync {
    /// Validates the arguments before falling back to `gcloud` for the token.
    async fn into_config(self) -> Result<Config> {
        if self
            .source
            .to_str()
            .is_some_and(|source| source.starts_with("gs://"))
        {
            bail!("source must be a local directory");
        }
        let compression = compression(&self);
        let (bucket, prefix) = parse_destination(&self.destination)?;
        let concurrency =
            Bounds::new(self.concurrency, self.min_concurrency, self.max_concurrency)?;
        let token = match self.token.filter(|token| !token.trim().is_empty()) {
            Some(token) => token,
            None => gcloud_token().await?,
        };
        Ok(Config {
            source: self.source,
            bucket,
            prefix: prefix.as_ref().map_or("", Prefix::as_str).to_owned(),
            endpoint: self.endpoint,
            token: token.into(),
            cache_control: self.cache_control,
            compression,
            crc32c: !self.no_crc32c,
            concurrency,
            order: self.order,
            max_attempts: self.max_attempts,
            backoff_base: DEFAULT_BACKOFF_BASE,
            timeout: Duration::from_secs(self.timeout),
            stats_interval: Duration::from_secs(self.stats_interval),
            stats_file: self.stats_file,
            delete_unmatched: self.delete_unmatched_destination_objects.then_some(
                DeleteUnmatched {
                    keep: self.keep_unmatched,
                },
            ),
            dry_run: self.dry_run,
            skip_unchanged: self.skip_unchanged,
        })
    }
}

async fn main_inner() -> Result<()> {
    let Command::Rsync(rsync) = Cli::parse().command;
    let config = rsync.into_config().await?;
    let summary = run(config).await?;
    println!("{summary}");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match main_inner().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARGV: [&str; 5] = ["rucs", "rsync", "-r", "dir", "gs://bucket"];

    fn parse(args: &[&str]) -> Option<Rsync> {
        let cli = Cli::try_parse_from(ARGV.into_iter().chain(args.iter().copied())).ok()?;
        let Command::Rsync(rsync) = cli.command;
        Some(rsync)
    }

    #[test]
    fn destination_is_split_into_bucket_and_prefix() {
        struct Case {
            destination: &'static str,
            expected: Option<(&'static str, &'static str)>,
        }
        let cases = [
            Case {
                destination: "gs://bucket",
                expected: Some(("bucket", "")),
            },
            Case {
                destination: "gs://bucket/",
                expected: Some(("bucket", "")),
            },
            Case {
                destination: "gs://bucket/deployments/1/",
                expected: Some(("bucket", "deployments/1")),
            },
            Case {
                destination: "gs://bucket/a/b/",
                expected: Some(("bucket", "a/b")),
            },
            Case {
                destination: "gs://bucket//",
                expected: None,
            },
            Case {
                destination: "gs://bucket//a/b",
                expected: None,
            },
            Case {
                destination: "gs://bucket/a//b",
                expected: None,
            },
            Case {
                destination: "gs://bucket/a/b//",
                expected: None,
            },
            Case {
                destination: "bucket/prefix",
                expected: None,
            },
            Case {
                destination: "gs:///prefix",
                expected: None,
            },
            Case {
                destination: "gs://bucket/a/b",
                expected: Some(("bucket", "a/b")),
            },
            Case {
                destination: "gs://bucket/a/../b",
                expected: None,
            },
            Case {
                destination: "gs://bucket/./a",
                expected: None,
            },
        ];
        for case in cases {
            let actual = parse_destination(case.destination).ok();
            let actual = actual.as_ref().map(|(bucket, prefix)| {
                (bucket.as_str(), prefix.as_ref().map_or("", Prefix::as_str))
            });
            assert_eq!(actual, case.expected, "{}", case.destination);
        }
    }

    #[test]
    fn compression_is_opt_in() {
        struct Case {
            args: &'static [&'static str],
            expected: Option<Compression>,
        }
        let cases = [
            Case {
                args: &[],
                expected: Some(Compression::None),
            },
            Case {
                args: &["--zstd-level", "1"],
                expected: Some(Compression::Zstd(1)),
            },
            Case {
                args: &["--gzip-level", "6"],
                expected: Some(Compression::Gzip(6)),
            },
            Case {
                args: &["--gzip-level", "0"],
                expected: None,
            },
            Case {
                args: &["--zstd-level"],
                expected: None,
            },
            Case {
                args: &["--zstd-level", "3", "--gzip-level", "6"],
                expected: None,
            },
            Case {
                args: &["--gzip-level", "10"],
                expected: None,
            },
        ];
        for case in cases {
            let actual = parse(case.args).map(|rsync| compression(&rsync));
            assert_eq!(actual, case.expected, "{:?}", case.args);
        }
    }

    #[test]
    fn order_argument_parses_correctly() {
        struct Case {
            args: &'static [&'static str],
            expected: Option<Order>,
        }
        let cases = [
            Case {
                args: &[],
                expected: Some(Order::LargeSeed),
            },
            Case {
                args: &["--order", "random"],
                expected: Some(Order::Random),
            },
            Case {
                args: &["--order", "seed"],
                expected: Some(Order::Seed),
            },
            Case {
                args: &["--order", "large-seed"],
                expected: Some(Order::LargeSeed),
            },
            Case {
                args: &["--order", "spread"],
                expected: Some(Order::Spread),
            },
            Case {
                args: &["--order", "sorted"],
                expected: None,
            },
        ];
        for case in cases {
            let actual = parse(case.args).map(|cli| cli.order);
            assert_eq!(actual, case.expected, "{:?}", case.args);
        }
    }

    #[test]
    fn invalid_arguments_are_rejected() {
        struct Case {
            args: &'static [&'static str],
            valid: bool,
        }
        let cases = [
            Case {
                args: &[],
                valid: true,
            },
            Case {
                args: &["--delete-unmatched-destination-objects"],
                valid: true,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "static/",
                ],
                valid: true,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "a",
                    "--keep-unmatched",
                    "b",
                    "--dry-run",
                ],
                valid: true,
            },
            Case {
                args: &["--keep-unmatched", "static/"],
                valid: false,
            },
            Case {
                args: &["--dry-run"],
                valid: true,
            },
            Case {
                args: &["--skip-unchanged", "--dry-run"],
                valid: true,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "/",
                ],
                valid: false,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "a/../b",
                ],
                valid: false,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "a//b",
                ],
                valid: false,
            },
            Case {
                args: &[
                    "--delete-unmatched-destination-objects",
                    "--keep-unmatched",
                    "a/b//",
                ],
                valid: false,
            },
            Case {
                args: &["--max-attempts", "0"],
                valid: false,
            },
            Case {
                args: &["--max-attempts", "1"],
                valid: true,
            },
            Case {
                args: &["--timeout", "0"],
                valid: false,
            },
            Case {
                args: &["--timeout", "1"],
                valid: true,
            },
            Case {
                args: &["--min-concurrency", "0"],
                valid: false,
            },
            Case {
                args: &["--min-concurrency", "1"],
                valid: true,
            },
            Case {
                args: &["--concurrency", "0"],
                valid: false,
            },
            Case {
                args: &["--max-concurrency", "0"],
                valid: false,
            },
            Case {
                args: &["--stats-interval", "0"],
                valid: false,
            },
            Case {
                args: &["--stats-interval", "1"],
                valid: true,
            },
            Case {
                args: &["--zstd-level", "0"],
                valid: false,
            },
            Case {
                args: &["--zstd-level", "3"],
                valid: true,
            },
        ];
        for case in cases {
            assert_eq!(parse(case.args).is_some(), case.valid, "{:?}", case.args);
        }
    }
}
