use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::builder::RangedU64ValueParser;
use clap::{Args, Parser, Subcommand};
use rucs::limiter::Bounds;
use rucs::order::Order;
use rucs::{
    Compression, Config, DEFAULT_BACKOFF_BASE, DEFAULT_ENDPOINT, DeleteUnmatched, Prefix, Source,
    Target, remove, run,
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
    /// Upload files to Cloud Storage, like `gcloud storage cp`.
    Cp(Cp),
    /// Delete every object below prefixes, like `gcloud storage rm -r`.
    Rm(Rm),
}

#[derive(Args)]
struct Rsync {
    /// Upload subdirectories too. Required: a non-recursive upload is not supported.
    #[arg(short, long, required = true)]
    recursive: bool,

    /// Directory to upload.
    source: PathBuf,

    /// Destinations, as `gs://<bucket>[/<prefix>]`; each receives every file.
    #[arg(required = true)]
    destinations: Vec<String>,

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

    #[command(flatten)]
    options: Options,
}

#[derive(Args)]
#[command(override_usage = "rucs cp [OPTIONS] <SOURCE>... <DESTINATION>...")]
struct Cp {
    /// Not supported: `rucs rsync -r` uploads directories.
    #[arg(short, long, hide = true)]
    recursive: bool,

    /// Files to upload, then one or more destinations: `gs://<bucket>/<object>` for one file, or `gs://<bucket>[/<prefix>/]` to keep the file names.
    #[arg(required = true, num_args = 2.., value_name = "PATH")]
    paths: Vec<String>,

    #[command(flatten)]
    options: Options,
}

#[derive(Args)]
struct Rm {
    /// Delete every object below the prefixes. Required: deleting single objects is not supported.
    #[arg(short, long, required = true)]
    recursive: bool,

    /// Prefixes to delete, as `gs://<bucket>/<prefix>`; never a whole bucket.
    #[arg(required = true, value_name = "URL")]
    urls: Vec<String>,

    /// Delete nothing; list every object and folder that would be deleted.
    #[arg(long)]
    dry_run: bool,

    #[command(flatten)]
    requests: Requests,
}

/// Options of every upload.
#[derive(Args)]
struct Options {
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

    /// Upload sequence: `*seed` write one file per folder first, `spread` spaces the files of a folder evenly.
    #[arg(long, value_enum, default_value_t)]
    order: Order,

    /// Write the throughput samples and a final summary to this JSON Lines file.
    #[arg(long)]
    stats_file: Option<PathBuf>,

    #[command(flatten)]
    requests: Requests,
}

/// Options of every command that sends requests.
#[derive(Args)]
struct Requests {
    /// OAuth access token; for the default endpoint only, falls back to `gcloud auth print-access-token`.
    #[arg(long, env = "GCS_ACCESS_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Initial number of concurrent requests.
    #[arg(long, default_value_t = 128, value_parser = positive_usize())]
    concurrency: usize,

    /// Lower bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 8, value_parser = positive_usize())]
    min_concurrency: usize,

    /// Upper bound for the adaptive concurrency limit.
    #[arg(long, default_value_t = 2048, value_parser = positive_usize())]
    max_concurrency: usize,

    /// Attempts per request before giving up.
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..))]
    max_attempts: u32,

    /// Per-request timeout in seconds.
    #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
    timeout: u64,

    /// Seconds between throughput samples.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    stats_interval: u64,

    /// Cloud Storage endpoint (XML and JSON API); must use https, except for loopback hosts.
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

fn is_remote(path: &Path) -> bool {
    path.to_str().is_some_and(|path| path.starts_with("gs://"))
}

/// Names the object of each source: the destination itself, or the file name
/// below it if it ends with `/` or is a whole bucket.
/// Splits `cp` arguments into sources and the trailing `gs://` destinations.
///
/// Sources must be local, so the first argument is a source even if it is remote, to be rejected as one.
fn split_copy_paths(mut paths: Vec<String>) -> (Vec<PathBuf>, Vec<String>) {
    let split = paths
        .iter()
        .rposition(|path| !path.starts_with("gs://"))
        .map_or(1, |last_source| last_source + 1)
        .min(paths.len() - 1);
    let destinations = paths.split_off(split);
    (paths.into_iter().map(PathBuf::from).collect(), destinations)
}

/// The target of each destination, which must all name the objects alike.
fn copy_targets(sources: Vec<PathBuf>, destinations: &[String]) -> Result<(Vec<Target>, Source)> {
    if sources.iter().any(|source| is_remote(source)) {
        bail!("sources must be local files");
    }
    let mut targets = Vec::with_capacity(destinations.len());
    let mut named: Option<Vec<(PathBuf, String)>> = None;
    for destination in destinations {
        let (target, files) = copy_target(sources.clone(), destination)?;
        match &named {
            Some(named) if *named != files => {
                bail!("destinations must name the uploaded objects alike")
            }
            Some(_) => {}
            None => named = Some(files),
        }
        targets.push(target);
    }
    check_overlaps(&targets)?;
    Ok((targets, Source::Files(named.unwrap_or_default())))
}

fn copy_target(
    sources: Vec<PathBuf>,
    destination: &str,
) -> Result<(Target, Vec<(PathBuf, String)>)> {
    let (bucket, prefix) = parse_destination(destination)?;
    let (prefix, name) = match prefix {
        Some(object) if !destination.ends_with('/') => {
            if sources.len() > 1 {
                bail!("destination must end with / to copy several files");
            }
            match object.as_str().rsplit_once('/') {
                Some((prefix, name)) => (Some(Prefix::new(prefix)?), Some(name.to_owned())),
                None => (None, Some(object.as_str().to_owned())),
            }
        }
        prefix => (prefix, None),
    };
    let mut files = Vec::with_capacity(sources.len());
    let mut names = HashSet::new();
    for source in sources {
        let name = match &name {
            Some(name) => name.clone(),
            None => source
                .file_name()
                .and_then(|name| name.to_str())
                .with_context(|| format!("{} has no UTF-8 file name", source.display()))?
                .to_owned(),
        };
        if !names.insert(name.clone()) {
            bail!("several sources would be uploaded as {name}");
        }
        files.push((source, name));
    }
    let prefix = prefix.map_or_else(String::new, |prefix| prefix.as_str().to_owned());
    let target = Target {
        bucket,
        prefix,
        delete_unmatched: None,
    };
    Ok((target, files))
}

/// Rejects targets that share objects, which one would overwrite or delete in the other.
fn check_overlaps(targets: &[Target]) -> Result<()> {
    for (index, target) in targets.iter().enumerate() {
        if let Some(other) = targets[..index].iter().find(|other| other.overlaps(target)) {
            bail!("destinations {other} and {target} overlap");
        }
    }
    Ok(())
}

// The Windows SDK ships a batch file, which is only found with its extension.
const GCLOUD: &str = if cfg!(windows) {
    "gcloud.cmd"
} else {
    "gcloud"
};

#[derive(Debug, PartialEq)]
enum TokenSource {
    Given(String),
    Gcloud,
}

/// The `gcloud` token is only for Google's endpoint, so a custom one must not receive it.
fn token_source(endpoint: &str, token: Option<String>) -> Result<TokenSource> {
    if let Some(token) = token.filter(|token| !token.trim().is_empty()) {
        return Ok(TokenSource::Given(token));
    }
    if endpoint.trim_end_matches('/') == DEFAULT_ENDPOINT {
        return Ok(TokenSource::Gcloud);
    }
    bail!(
        "a custom --endpoint needs --token or GCS_ACCESS_TOKEN: the gcloud token is only used for {DEFAULT_ENDPOINT}"
    )
}

async fn gcloud_token(gcloud: &str) -> Result<String> {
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
    async fn into_config(self) -> Result<Config> {
        if is_remote(&self.source) {
            bail!("source must be a local directory");
        }
        let targets = self
            .destinations
            .iter()
            .map(|destination| {
                let (bucket, prefix) = parse_destination(destination)?;
                Ok(Target {
                    bucket,
                    prefix: prefix.as_ref().map_or("", Prefix::as_str).to_owned(),
                    delete_unmatched: self.delete_unmatched_destination_objects.then(|| {
                        DeleteUnmatched {
                            keep: self.keep_unmatched.clone(),
                        }
                    }),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        check_overlaps(&targets)?;
        let upload = (targets, Source::Directory(self.source));
        self.options
            .into_config(upload, self.dry_run, self.skip_unchanged)
            .await
    }
}

impl Cp {
    async fn into_config(self) -> Result<Config> {
        if self.recursive {
            bail!("cp does not upload directories; use `rucs rsync -r`");
        }
        let (sources, destinations) = split_copy_paths(self.paths);
        let upload = copy_targets(sources, &destinations)?;
        self.options.into_config(upload, false, false).await
    }
}

impl Options {
    /// Files are stored as they are unless a level is given, like `gcloud storage` does.
    fn compression(&self) -> Compression {
        match (self.zstd_level, self.gzip_level) {
            (Some(level), _) => Compression::Zstd(level),
            (None, Some(level)) => Compression::Gzip(level),
            (None, None) => Compression::None,
        }
    }

    async fn into_config(
        self,
        (targets, source): (Vec<Target>, Source),
        dry_run: bool,
        skip_unchanged: bool,
    ) -> Result<Config> {
        let compression = self.compression();
        Ok(Config {
            cache_control: self.cache_control,
            compression,
            crc32c: !self.no_crc32c,
            order: self.order,
            stats_file: self.stats_file,
            dry_run,
            skip_unchanged,
            ..self.requests.into_config(targets, source).await?
        })
    }
}

impl Requests {
    /// Validates the arguments before falling back to `gcloud` for the token.
    ///
    /// The upload options are left at the defaults of `gcloud storage`.
    async fn into_config(self, targets: Vec<Target>, source: Source) -> Result<Config> {
        let concurrency =
            Bounds::new(self.concurrency, self.min_concurrency, self.max_concurrency)?;
        let token = match token_source(&self.endpoint, self.token)? {
            TokenSource::Given(token) => token,
            TokenSource::Gcloud => gcloud_token(GCLOUD).await?,
        };
        Ok(Config {
            source,
            targets,
            endpoint: self.endpoint,
            token: token.into(),
            cache_control: None,
            compression: Compression::None,
            crc32c: true,
            concurrency,
            order: Order::default(),
            max_attempts: self.max_attempts,
            backoff_base: DEFAULT_BACKOFF_BASE,
            timeout: Duration::from_secs(self.timeout),
            stats_interval: Duration::from_secs(self.stats_interval),
            stats_file: None,
            dry_run: false,
            skip_unchanged: false,
        })
    }
}

impl Rm {
    async fn into_config(self) -> Result<Config> {
        let targets = self
            .urls
            .iter()
            .map(|url| {
                let (bucket, prefix) = parse_destination(url)?;
                let Some(prefix) = prefix else {
                    bail!("rm needs a prefix, not a whole bucket: {url}");
                };
                if prefix.as_str().contains(['*', '?', '[']) {
                    bail!("rm does not support wildcards: {url}");
                }
                Ok(Target {
                    bucket,
                    prefix: prefix.as_str().to_owned(),
                    delete_unmatched: None,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        check_overlaps(&targets)?;
        // `rm` uploads nothing.
        let config = self
            .requests
            .into_config(targets, Source::Files(Vec::new()));
        Ok(Config {
            dry_run: self.dry_run,
            ..config.await?
        })
    }
}

async fn main_inner() -> Result<()> {
    let config = match Cli::parse().command {
        Command::Rsync(rsync) => rsync.into_config().await?,
        Command::Cp(cp) => cp.into_config().await?,
        Command::Rm(rm) => {
            let removal = remove(rm.into_config().await?).await?;
            println!("{removal}");
            return Ok(());
        }
    };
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
        match cli.command {
            Command::Rsync(rsync) => Some(rsync),
            Command::Cp(_) | Command::Rm(_) => None,
        }
    }

    #[test]
    fn rm_takes_prefixes_that_do_not_overlap() {
        struct Case {
            urls: &'static [&'static str],
            /// The error, or `None` if accepted.
            error: Option<&'static str>,
        }
        let cases = [
            Case {
                urls: &["gs://one/experiments/1", "gs://two/experiments/1/"],
                error: None,
            },
            Case {
                urls: &["gs://one/a", "gs://one/a-old"],
                error: None,
            },
            Case {
                urls: &["gs://one"],
                error: Some("rm needs a prefix, not a whole bucket: gs://one"),
            },
            Case {
                urls: &["gs://one/a", "gs://two/"],
                error: Some("rm needs a prefix, not a whole bucket: gs://two/"),
            },
            Case {
                urls: &["gs://one/a", "gs://one/a/b"],
                error: Some("destinations gs://one/a and gs://one/a/b overlap"),
            },
            Case {
                urls: &["gs://one/a/*"],
                error: Some("rm does not support wildcards: gs://one/a/*"),
            },
            Case {
                urls: &["gs://one/a/../b"],
                error: Some(
                    "invalid destination: prefix must not contain empty, `.` or `..` segments",
                ),
            },
            Case {
                urls: &["one/a"],
                error: Some("destination must start with gs://"),
            },
        ];
        for case in cases {
            let argv = ["rucs", "rm", "-r", "--token", "token"];
            let cli = Cli::try_parse_from(argv.iter().chain(case.urls)).unwrap();
            let Command::Rm(rm) = cli.command else {
                panic!("not rm");
            };
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let actual = runtime
                .block_on(rm.into_config())
                .err()
                .map(|error| format!("{error:#}"));
            assert_eq!(actual.as_deref(), case.error, "{:?}", case.urls);
        }
    }

    #[test]
    fn copies_are_named_after_the_destination_or_the_files() {
        struct Case {
            sources: &'static [&'static str],
            destination: &'static str,
            /// Prefix and object names, or `None` if rejected.
            expected: Option<(&'static str, &'static [&'static str])>,
        }
        let cases = [
            Case {
                sources: &["out/build.html"],
                destination: "gs://bucket/site/index.html",
                expected: Some(("site", &["index.html"])),
            },
            Case {
                sources: &["out/build.html"],
                destination: "gs://bucket/index.html",
                expected: Some(("", &["index.html"])),
            },
            Case {
                sources: &["out/a.html", "b.css"],
                destination: "gs://bucket/site/",
                expected: Some(("site", &["a.html", "b.css"])),
            },
            Case {
                sources: &["out/a.html"],
                destination: "gs://bucket",
                expected: Some(("", &["a.html"])),
            },
            Case {
                sources: &["out/a.html", "b.css"],
                destination: "gs://bucket/site",
                expected: None,
            },
            Case {
                sources: &["a/x.html", "b/x.html"],
                destination: "gs://bucket/site/",
                expected: None,
            },
            Case {
                sources: &["gs://other/a.html"],
                destination: "gs://bucket/site/",
                expected: None,
            },
            Case {
                sources: &["a.html"],
                destination: "gs://bucket/site/../index.html",
                expected: None,
            },
            Case {
                sources: &[".."],
                destination: "gs://bucket/site/",
                expected: None,
            },
        ];
        for case in cases {
            let sources = case.sources.iter().map(PathBuf::from).collect();
            let actual = copy_targets(sources, &[case.destination.to_owned()]).ok();
            let actual = actual.as_ref().map(|(targets, source)| {
                let prefix = targets[0].prefix.as_str();
                let Source::Files(files) = source else {
                    panic!("not files");
                };
                let names: Vec<_> = files.iter().map(|(_, name)| name.as_str()).collect();
                (prefix, names)
            });
            let expected = case
                .expected
                .map(|(prefix, names)| (prefix, names.to_vec()));
            assert_eq!(
                actual, expected,
                "{:?} to {}",
                case.sources, case.destination
            );
        }
    }

    #[test]
    fn copy_paths_end_with_the_destinations() {
        struct Case {
            paths: &'static [&'static str],
            sources: &'static [&'static str],
            destinations: &'static [&'static str],
        }
        let cases = [
            Case {
                paths: &["a", "gs://one/"],
                sources: &["a"],
                destinations: &["gs://one/"],
            },
            Case {
                paths: &["a", "b", "gs://one/", "gs://two/"],
                sources: &["a", "b"],
                destinations: &["gs://one/", "gs://two/"],
            },
            Case {
                paths: &["gs://one/a", "gs://two/"],
                sources: &["gs://one/a"],
                destinations: &["gs://two/"],
            },
            Case {
                paths: &["a", "gs://one/", "b", "gs://two/"],
                sources: &["a", "gs://one/", "b"],
                destinations: &["gs://two/"],
            },
            Case {
                paths: &["a", "b"],
                sources: &["a"],
                destinations: &["b"],
            },
        ];
        for case in cases {
            let paths = case.paths.iter().map(|path| (*path).to_owned()).collect();
            let (sources, destinations) = split_copy_paths(paths);
            let sources: Vec<_> = sources.iter().map(|s| s.to_str().unwrap()).collect();
            assert_eq!(sources, case.sources, "{:?}", case.paths);
            assert_eq!(destinations, case.destinations, "{:?}", case.paths);
        }
    }

    #[test]
    fn copies_to_several_destinations_name_the_objects_alike() {
        struct Case {
            sources: &'static [&'static str],
            destinations: &'static [&'static str],
            /// The error, or `None` if accepted.
            error: Option<&'static str>,
        }
        let cases = [
            Case {
                sources: &["out/a.html", "b.css"],
                destinations: &["gs://one/site/", "gs://two/"],
                error: None,
            },
            Case {
                sources: &["out/build.html"],
                destinations: &["gs://one/site/index.html", "gs://two/index.html"],
                error: None,
            },
            Case {
                sources: &["out/build.html"],
                destinations: &["gs://one/site/", "gs://two/index.html"],
                error: Some("destinations must name the uploaded objects alike"),
            },
            Case {
                sources: &["a.html"],
                destinations: &["gs://one/site/", "gs://one/site/static/"],
                error: Some("destinations gs://one/site and gs://one/site/static overlap"),
            },
        ];
        for case in cases {
            let sources = case.sources.iter().map(PathBuf::from).collect();
            let destinations: Vec<_> = case.destinations.iter().map(|d| (*d).to_owned()).collect();
            let actual = copy_targets(sources, &destinations)
                .err()
                .map(|error| format!("{error:#}"));
            assert_eq!(actual.as_deref(), case.error, "{:?}", case.destinations);
        }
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
    fn rsync_takes_one_or_more_destinations_that_do_not_overlap() {
        struct Case {
            destinations: &'static [&'static str],
            /// The error, or `None` if accepted.
            error: Option<&'static str>,
        }
        let cases = [
            Case {
                destinations: &["gs://one/fred"],
                error: None,
            },
            Case {
                destinations: &["gs://one/fred", "gs://two/fred", "gs://three/fred"],
                error: None,
            },
            Case {
                destinations: &["gs://one/fred", "gs://one/fred-old"],
                error: None,
            },
            Case {
                destinations: &["gs://one/fred", "gs://one/fred/"],
                error: Some("destinations gs://one/fred and gs://one/fred overlap"),
            },
            Case {
                destinations: &["gs://one/fred", "gs://two", "gs://one/fred/static"],
                error: Some("destinations gs://one/fred and gs://one/fred/static overlap"),
            },
            Case {
                destinations: &["gs://one/fred", "two/fred"],
                error: Some("destination must start with gs://"),
            },
        ];
        for case in cases {
            let rsync = Rsync {
                recursive: true,
                source: PathBuf::from("dir"),
                destinations: case.destinations.iter().map(|d| (*d).to_owned()).collect(),
                delete_unmatched_destination_objects: false,
                keep_unmatched: Vec::new(),
                dry_run: false,
                skip_unchanged: false,
                options: parse(&["--token", "token"]).unwrap().options,
            };
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let actual = runtime
                .block_on(rsync.into_config())
                .err()
                .map(|error| format!("{error:#}"));
            assert_eq!(actual.as_deref(), case.error, "{:?}", case.destinations);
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
            let actual = parse(case.args).map(|rsync| rsync.options.compression());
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
            let actual = parse(case.args).map(|rsync| rsync.options.order);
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

    #[test]
    fn gcloud_token_only_for_the_default_endpoint() {
        struct Case {
            name: &'static str,
            endpoint: &'static str,
            token: Option<&'static str>,
            expected: Option<TokenSource>,
        }
        let given = |token: &str| Some(TokenSource::Given(token.to_owned()));
        let cases = [
            Case {
                name: "default endpoint without token",
                endpoint: DEFAULT_ENDPOINT,
                token: None,
                expected: Some(TokenSource::Gcloud),
            },
            Case {
                name: "default endpoint with trailing slash",
                endpoint: "https://storage.googleapis.com/",
                token: None,
                expected: Some(TokenSource::Gcloud),
            },
            Case {
                name: "default endpoint with empty token",
                endpoint: DEFAULT_ENDPOINT,
                token: Some(" "),
                expected: Some(TokenSource::Gcloud),
            },
            Case {
                name: "default endpoint with token",
                endpoint: DEFAULT_ENDPOINT,
                token: Some("secret"),
                expected: given("secret"),
            },
            Case {
                name: "custom endpoint with token",
                endpoint: "https://emulator.example",
                token: Some("secret"),
                expected: given("secret"),
            },
            Case {
                name: "custom endpoint without token",
                endpoint: "https://emulator.example",
                token: None,
                expected: None,
            },
            Case {
                name: "custom endpoint with empty token",
                endpoint: "http://localhost:4443",
                token: Some(""),
                expected: None,
            },
            Case {
                name: "lookalike endpoint",
                endpoint: "https://storage.googleapis.com.example",
                token: None,
                expected: None,
            },
        ];
        for case in cases {
            let actual = token_source(case.endpoint, case.token.map(str::to_owned));
            match case.expected {
                Some(expected) => assert_eq!(actual.unwrap(), expected, "{}", case.name),
                None => {
                    let error = actual.unwrap_err().to_string();
                    assert!(
                        error.contains("custom --endpoint needs --token or GCS_ACCESS_TOKEN"),
                        "{}: {error}",
                        case.name
                    );
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gcloud_token_is_read_from_the_command() {
        use std::os::unix::fs::PermissionsExt;

        struct Case {
            name: &'static str,
            script: &'static str,
            expected: Result<&'static str, &'static str>,
        }
        let cases = [
            Case {
                name: "token",
                script: "echo ' from-gcloud '",
                expected: Ok("from-gcloud"),
            },
            Case {
                name: "failure",
                script: "echo 'not logged in' >&2; exit 1",
                expected: Err("gcloud auth print-access-token failed: not logged in"),
            },
            Case {
                name: "nothing printed",
                script: "true",
                expected: Err("printed an empty token"),
            },
        ];
        let dir = tempfile::tempdir().unwrap();
        for case in cases {
            let path = dir.path().join("gcloud");
            std::fs::write(&path, format!("#!/bin/sh\n{}\n", case.script)).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            let actual = gcloud_token(path.to_str().unwrap()).await;
            match case.expected {
                Ok(token) => assert_eq!(actual.unwrap(), token, "{}", case.name),
                Err(message) => {
                    let error = format!("{:#}", actual.unwrap_err());
                    assert!(error.contains(message), "{}: {error}", case.name);
                }
            }
        }
    }
}
