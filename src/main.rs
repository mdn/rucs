use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use clap::builder::RangedU64ValueParser;
use rucs::limiter::Bounds;
use rucs::order::Order;
use rucs::{
    Compression, Config, DEFAULT_BACKOFF_BASE, DEFAULT_ENDPOINT, Obsolete, Prefix, Scope, run,
};

// musl's allocator takes a global lock, which throttles compression on all cores.
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Upload a directory to Cloud Storage.
#[derive(Parser)]
#[command(version)]
struct Cli {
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

    /// zstd level (1-22) for compressible files.
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(i32).range(1..=22))]
    zstd_level: i32,

    /// gzip level (1-9) for compressible files, instead of zstd.
    #[arg(long, conflicts_with = "zstd_level", value_parser = clap::value_parser!(u32).range(1..=9))]
    gzip_level: Option<u32>,

    /// Upload every file uncompressed.
    #[arg(long, conflicts_with_all = ["zstd_level", "gzip_level"])]
    no_compression: bool,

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

    /// Write the throughput samples to this CSV file.
    #[arg(long)]
    stats_file: Option<PathBuf>,

    /// After a fully successful upload, delete the objects under the destination prefix that were not uploaded.
    #[arg(long)]
    delete_obsolete: bool,

    /// With --delete-obsolete: never delete objects under this prefix, relative to the destination (repeatable).
    #[arg(long, requires = "delete_obsolete", value_parser = non_empty)]
    keep: Vec<String>,

    /// With --delete-obsolete: only list the objects that would be deleted.
    #[arg(long, requires = "delete_obsolete")]
    dry_run: bool,

    /// Cloud Storage endpoint (XML and JSON API).
    #[arg(long, default_value = DEFAULT_ENDPOINT)]
    endpoint: String,
}

fn positive_usize() -> RangedU64ValueParser<usize> {
    RangedU64ValueParser::new().range(1..)
}

fn non_empty(value: &str) -> Result<String, String> {
    match value.trim_matches('/') {
        "" => Err("must not be empty".to_owned()),
        _ => Ok(value.to_owned()),
    }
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
    let prefix = match prefix.trim_matches('/') {
        "" => None,
        prefix => Some(Prefix::new(prefix)?),
    };
    Ok((bucket.to_owned(), prefix))
}

fn compression(cli: &Cli) -> Compression {
    match cli.gzip_level {
        _ if cli.no_compression => Compression::None,
        Some(level) => Compression::Gzip(level),
        None => Compression::Zstd(cli.zstd_level),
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

impl Cli {
    /// Validates the arguments before falling back to `gcloud` for the token.
    async fn into_config(self) -> Result<Config> {
        let compression = compression(&self);
        let (bucket, prefix) = parse_destination(&self.destination)?;
        let scope = match (prefix, self.delete_obsolete) {
            (Some(prefix), delete_obsolete) => Scope::Prefix {
                prefix,
                delete_obsolete: delete_obsolete.then_some(Obsolete {
                    keep: self.keep,
                    dry_run: self.dry_run,
                }),
            },
            (None, false) => Scope::Bucket,
            (None, true) => {
                bail!("--delete-obsolete needs a destination prefix, not a whole bucket")
            }
        };
        let concurrency =
            Bounds::new(self.concurrency, self.min_concurrency, self.max_concurrency)?;
        let token = match self.token.filter(|token| !token.trim().is_empty()) {
            Some(token) => token,
            None => gcloud_token().await?,
        };
        Ok(Config {
            source: self.source,
            bucket,
            scope,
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
        })
    }
}

async fn main_inner() -> Result<()> {
    let config = Cli::parse().into_config().await?;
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

    const ARGV: [&str; 3] = ["rucs", "dir", "gs://bucket"];

    fn parse(args: &[&str]) -> Option<Cli> {
        Cli::try_parse_from(ARGV.into_iter().chain(args.iter().copied())).ok()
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
                destination: "bucket/prefix",
                expected: None,
            },
            Case {
                destination: "gs:///prefix",
                expected: None,
            },
            Case {
                destination: "gs://bucket/a//b",
                expected: None,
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
    fn compression_defaults_to_zstd_3() {
        struct Case {
            args: &'static [&'static str],
            expected: Option<Compression>,
        }
        let cases = [
            Case {
                args: &[],
                expected: Some(Compression::Zstd(3)),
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
                args: &["--no-compression"],
                expected: Some(Compression::None),
            },
            Case {
                args: &["--gzip-level", "0"],
                expected: None,
            },
            Case {
                args: &["--no-compression", "--gzip-level", "6"],
                expected: None,
            },
            Case {
                args: &["--no-compression", "--zstd-level", "3"],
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
            let actual = parse(case.args).map(|cli| compression(&cli));
            assert_eq!(actual, case.expected, "{:?}", case.args);
        }
    }

    #[test]
    fn order_defaults_to_large_seed() {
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
                args: &["--delete-obsolete"],
                valid: true,
            },
            Case {
                args: &["--delete-obsolete", "--keep", "static/"],
                valid: true,
            },
            Case {
                args: &[
                    "--delete-obsolete",
                    "--keep",
                    "a",
                    "--keep",
                    "b",
                    "--dry-run",
                ],
                valid: true,
            },
            Case {
                args: &["--keep", "static/"],
                valid: false,
            },
            Case {
                args: &["--dry-run"],
                valid: false,
            },
            Case {
                args: &["--delete-obsolete", "--keep", "/"],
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
