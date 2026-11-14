use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use rucs::limiter::Bounds;
use rucs::order::Order;
use rucs::{Compression, Config, DEFAULT_ENDPOINT, Obsolete, run};

/// Upload a directory to Cloud Storage, adapting concurrency to API backpressure.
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

    /// gzip level (1-9) for compressible files, instead of zstd; 0 disables compression.
    #[arg(long, conflicts_with = "zstd_level", value_parser = clap::value_parser!(u32).range(0..=9))]
    gzip_level: Option<u32>,

    /// Do not send the CRC32C of each object for Cloud Storage to verify.
    #[arg(long)]
    no_crc32c: bool,

    /// Initial number of concurrent requests.
    #[arg(long, default_value_t = 128)]
    concurrency: usize,

    /// Lower bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 8, value_parser = positive_usize)]
    min_concurrency: usize,

    /// Upper bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 2048)]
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
    #[arg(long, default_value_t = 5)]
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

fn positive_usize(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(0) => Err("must be at least 1".to_owned()),
        Ok(value) => Ok(value),
        Err(error) => Err(error.to_string()),
    }
}

fn non_empty(value: &str) -> Result<String, String> {
    match value.trim_matches('/') {
        "" => Err("must not be empty".to_owned()),
        _ => Ok(value.to_owned()),
    }
}

fn parse_destination(destination: &str) -> Result<(String, String)> {
    let Some(rest) = destination.strip_prefix("gs://") else {
        bail!("destination must start with gs://");
    };
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        bail!("destination has no bucket");
    }
    let prefix = prefix.trim_matches('/');
    // Uploads and the listing for --delete-obsolete would resolve these differently.
    if !prefix.is_empty()
        && prefix
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
    {
        bail!("destination prefix must not contain empty, `.` or `..` segments");
    }
    Ok((bucket.to_owned(), prefix.to_owned()))
}

fn compression(cli: &Cli) -> Compression {
    match cli.gzip_level {
        Some(0) => Compression::None,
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

async fn main_inner() -> Result<()> {
    let cli = Cli::parse();
    let compression = compression(&cli);
    let (bucket, prefix) = parse_destination(&cli.destination)?;
    if cli.min_concurrency > cli.max_concurrency {
        bail!(
            "--min-concurrency ({}) must not exceed --max-concurrency ({})",
            cli.min_concurrency,
            cli.max_concurrency
        );
    }
    let token = match cli.token.filter(|token| !token.trim().is_empty()) {
        Some(token) => token,
        None => gcloud_token().await?,
    };
    let summary = run(Config {
        source: cli.source,
        bucket,
        prefix,
        endpoint: cli.endpoint,
        token: token.into(),
        cache_control: cli.cache_control,
        compression,
        crc32c: !cli.no_crc32c,
        concurrency: Bounds {
            start: cli.concurrency,
            min: cli.min_concurrency,
            max: cli.max_concurrency,
        },
        order: cli.order,
        max_attempts: cli.max_attempts,
        backoff_base: Duration::from_millis(500),
        timeout: Duration::from_secs(cli.timeout),
        stats_interval: Duration::from_secs(cli.stats_interval.max(1)),
        stats_file: cli.stats_file,
        delete_obsolete: cli.delete_obsolete.then_some(Obsolete {
            keep: cli.keep,
            dry_run: cli.dry_run,
        }),
    })
    .await?;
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

    #[test]
    fn destination_is_split_into_bucket_and_prefix() {
        let cases = [
            ("gs://bucket", Some(("bucket", ""))),
            ("gs://bucket/", Some(("bucket", ""))),
            (
                "gs://bucket/deployments/1/",
                Some(("bucket", "deployments/1")),
            ),
            ("bucket/prefix", None),
            ("gs:///prefix", None),
            ("gs://bucket/a//b", None),
            ("gs://bucket/a/../b", None),
            ("gs://bucket/./a", None),
        ];
        for (destination, expected) in cases {
            let actual = parse_destination(destination).ok();
            let expected = expected.map(|(bucket, prefix)| (bucket.to_owned(), prefix.to_owned()));
            assert_eq!(actual, expected, "{destination}");
        }
    }

    #[test]
    fn compression_defaults_to_zstd_3() {
        let cases: [(&[&str], Option<Compression>); 6] = [
            (&[], Some(Compression::Zstd(3))),
            (&["--zstd-level", "1"], Some(Compression::Zstd(1))),
            (&["--gzip-level", "6"], Some(Compression::Gzip(6))),
            (&["--gzip-level", "0"], Some(Compression::None)),
            (&["--zstd-level", "3", "--gzip-level", "6"], None),
            (&["--gzip-level", "10"], None),
        ];
        for (args, expected) in cases {
            let argv = ["rucs", "dir", "gs://bucket"]
                .into_iter()
                .chain(args.iter().copied());
            let actual = Cli::try_parse_from(argv).ok().map(|cli| compression(&cli));
            assert_eq!(actual, expected, "{args:?}");
        }
    }

    #[test]
    fn order_defaults_to_large_seed() {
        let cases = [
            (None, Some(Order::LargeSeed)),
            (Some("random"), Some(Order::Random)),
            (Some("seed"), Some(Order::Seed)),
            (Some("large-seed"), Some(Order::LargeSeed)),
            (Some("spread"), Some(Order::Spread)),
            (Some("sorted"), None),
        ];
        for (value, expected) in cases {
            let argv = ["rucs", "dir", "gs://bucket"]
                .into_iter()
                .chain(value.into_iter().flat_map(|value| ["--order", value]));
            let actual = Cli::try_parse_from(argv).ok().map(|cli| cli.order);
            assert_eq!(actual, expected, "{value:?}");
        }
    }

    #[test]
    fn keep_and_dry_run_need_delete_obsolete() {
        let cases: [(&[&str], bool); 7] = [
            (&[], true),
            (&["--delete-obsolete"], true),
            (&["--delete-obsolete", "--keep", "static/"], true),
            (
                &[
                    "--delete-obsolete",
                    "--keep",
                    "a",
                    "--keep",
                    "b",
                    "--dry-run",
                ],
                true,
            ),
            (&["--keep", "static/"], false),
            (&["--dry-run"], false),
            (&["--delete-obsolete", "--keep", "/"], false),
        ];
        for (args, valid) in cases {
            let argv = ["rucs", "dir", "gs://bucket"]
                .into_iter()
                .chain(args.iter().copied());
            assert_eq!(Cli::try_parse_from(argv).is_ok(), valid, "{args:?}");
        }
    }

    #[test]
    fn zero_attempts_and_timeout_are_rejected() {
        let cases = [
            ("--max-attempts", "0", false),
            ("--max-attempts", "1", true),
            ("--timeout", "0", false),
            ("--timeout", "1", true),
            ("--min-concurrency", "0", false),
            ("--min-concurrency", "1", true),
            ("--zstd-level", "0", false),
            ("--zstd-level", "3", true),
        ];
        for (flag, value, valid) in cases {
            let result = Cli::try_parse_from(["rucs", "dir", "gs://bucket", flag, value]);
            assert_eq!(result.is_ok(), valid, "{flag} {value}");
        }
    }
}
