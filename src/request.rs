use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::backoff::{backoff, retry_after};
use crate::config::{Config, Target};
use crate::limiter::Limiter;
use crate::stats::Stats;

/// The token must not travel in clear text, except to a local emulator.
fn check_scheme(endpoint: &Url) -> Result<()> {
    let loopback = endpoint.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    match endpoint.scheme() {
        "https" => Ok(()),
        "http" if loopback => Ok(()),
        _ => bail!("endpoint {endpoint} must use https (http is only allowed for loopback hosts)"),
    }
}

/// Where and how requests are sent: the parts of `Config` that need parsing.
pub(crate) struct Remote {
    pub(crate) base_url: Url,
    pub(crate) cache_control: Option<HeaderValue>,
    client: Client,
}

impl Remote {
    pub(crate) fn new(config: &Config) -> Result<Self> {
        let base_url = Url::parse(&config.endpoint)
            .with_context(|| format!("invalid endpoint {}", config.endpoint))?;
        if base_url.cannot_be_a_base() {
            bail!("endpoint {base_url} cannot be a base URL");
        }
        check_scheme(&base_url)?;
        let cache_control = config
            .cache_control
            .as_deref()
            .map(|value| {
                HeaderValue::from_str(value)
                    .with_context(|| format!("invalid --cache-control value {value:?}"))
            })
            .transpose()?;
        let headers = HeaderMap::from_iter([(AUTHORIZATION, config.token.authorization()?)]);
        // One connection per request: multiplexing over HTTP/2 caused frequent
        // connection-level failures under load.
        let client = Client::builder()
            .http1_only()
            .default_headers(headers)
            .timeout(config.timeout)
            .connect_timeout(Duration::from_secs(10))
            // Every target is on the same endpoint, each with its own limit.
            .pool_max_idle_per_host(config.concurrency.max() * config.targets.len())
            .build()
            .context("cannot build HTTP client")?;
        Ok(Self {
            base_url,
            cache_control,
            client,
        })
    }

    /// Starts an authorized request.
    pub(crate) fn request(&self, method: Method, url: Url) -> RequestBuilder {
        self.client.request(method, url)
    }
}

pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) remote: Remote,
    /// One per target, in the order of `config.targets`: backpressure is per bucket.
    pub(crate) limiters: Vec<Arc<Limiter>>,
    pub(crate) stats: Arc<Stats>,
    pub(crate) cpu: Semaphore,
    pub(crate) abort: AtomicBool,
}

impl Shared {
    pub(crate) fn target(&self, target: usize) -> &Target {
        &self.config.targets[target]
    }

    fn several_targets(&self) -> bool {
        self.config.targets.len() > 1
    }

    /// Names `target` in messages, if there are several.
    pub(crate) fn label(&self, target: usize) -> Option<String> {
        self.several_targets()
            .then(|| self.target(target).to_string())
    }

    /// Names `key`, relative to `target`, with the target if there are several.
    pub(crate) fn describe_key(&self, target: usize, key: &str) -> String {
        match self.several_targets() {
            true => format!("{}/{key}", self.target(target)),
            false => key.to_owned(),
        }
    }

    /// Names the object `name` of the bucket of `target`, with the bucket if there are several targets.
    pub(crate) fn describe_object(&self, target: usize, name: &str) -> String {
        match self.several_targets() {
            true => format!("gs://{}/{name}", self.target(target).bucket),
            false => name.to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Put,
    List,
    Delete,
    /// Lists the folders of a bucket with hierarchical namespace.
    ListFolders,
    DeleteFolder,
}

impl Operation {
    /// Whether a `status` that is not a success still settles the request.
    fn accepts(self, status: StatusCode) -> bool {
        match self {
            // A delete wants the object gone, and leaves one alone that was replaced after listing.
            Operation::Delete => matches!(
                status,
                StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED
            ),
            // A bucket without hierarchical namespace has no folders to list.
            Operation::ListFolders => {
                matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND)
            }
            // A 409 means the folder is not empty, so something was written into it since listing.
            Operation::DeleteFolder => {
                matches!(status, StatusCode::NOT_FOUND | StatusCode::CONFLICT)
            }
            Operation::Put | Operation::List => false,
        }
    }

    /// Whether a fatal status stops the whole run.
    fn aborts_run(self) -> bool {
        // The listing runs alongside the upload, which must not stop because of it.
        !matches!(self, Operation::List | Operation::ListFolders)
    }

    /// Whether a retry for `cause` signals overload.
    fn is_backpressure(self, cause: Cause) -> bool {
        // Losing a race to create the parent folder is not overload.
        self != Operation::Put || cause != Cause::Status(StatusCode::CONFLICT)
    }
}

/// A response that settles the request.
pub(crate) struct Accepted {
    pub(crate) status: StatusCode,
    pub(crate) body: Bytes,
}

/// Why a request is retried, as counted in the retry statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    Timeout,
    Connect,
    Transport,
    Status(StatusCode),
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cause::Timeout => f.write_str("timeout"),
            Cause::Connect => f.write_str("connect"),
            Cause::Transport => f.write_str("transport"),
            Cause::Status(status) => write!(f, "{}", status.as_u16()),
        }
    }
}

enum Outcome {
    Accepted(Accepted),
    Retry {
        cause: Cause,
        reason: String,
        after: Option<Duration>,
    },
    Fatal {
        reason: String,
        abort: bool,
    },
}

/// What a status code means for `operation`, before the body is read.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Accept,
    Retry,
    Fatal { abort: bool },
}

/// Builds the URL of an object, failing unless it addresses exactly that name.
pub(crate) fn object_url(base: &Url, bucket: &str, prefix: &str, key: &str) -> Result<Url> {
    let prefix_segments: Vec<&str> = if prefix.is_empty() {
        Vec::new()
    } else {
        prefix.split('/').collect()
    };
    if prefix_segments.contains(&"") {
        bail!("prefix {prefix:?} must not contain empty segments");
    }
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
        .pop_if_empty()
        .push(bucket)
        .extend(&prefix_segments)
        .extend(key.split('/'));

    let expected: Vec<&str> = [bucket]
        .into_iter()
        .chain(prefix_segments.iter().copied())
        .chain(key.split('/'))
        .collect();
    let expected = format!("/{}", expected.join("/"));
    let base_path = base.path().trim_end_matches('/');
    let appended = url.path().strip_prefix(base_path).unwrap_or(url.path());
    let addressed = percent_decode_str(appended).decode_utf8_lossy();
    if addressed != expected {
        bail!("name {expected:?} would address {addressed:?}");
    }
    Ok(url)
}

/// Sends the request built by `build` until it is accepted, with the limiter of `target` and backoff.
pub(crate) async fn send(
    shared: &Shared,
    target: usize,
    operation: Operation,
    build: impl Fn() -> RequestBuilder,
) -> Result<Accepted> {
    let config = &shared.config;
    let limiter = &shared.limiters[target];
    let mut last_reason = String::new();
    for attempt in 0..config.max_attempts {
        if shared.abort.load(Ordering::Relaxed) {
            bail!("aborted");
        }
        let (outcome, generation) = {
            let permit = limiter.acquire().await;
            (
                classify(build().send().await, operation).await,
                permit.generation(),
            )
        };
        match outcome {
            Outcome::Accepted(accepted) => {
                limiter.on_success();
                return Ok(accepted);
            }
            Outcome::Fatal { reason, abort } => {
                if abort {
                    shared.abort.store(true, Ordering::Relaxed);
                }
                bail!(reason);
            }
            Outcome::Retry {
                cause,
                reason,
                after,
            } => {
                if operation.is_backpressure(cause) {
                    limiter.on_backpressure(generation);
                }
                last_reason = reason;
                if attempt + 1 == config.max_attempts {
                    break;
                }
                if shared.stats.retried(&cause.to_string()) {
                    eprintln!("first retry caused by {cause}: {last_reason}");
                }
                let delay = backoff(config.backoff_base, attempt);
                // A `Retry-After: 0` must not defeat the backoff.
                tokio::time::sleep(after.map_or(delay, |after| after.max(delay))).await;
            }
        }
    }
    bail!(
        "gave up after {} attempts: {last_reason}",
        config.max_attempts
    )
}

async fn classify(response: reqwest::Result<reqwest::Response>, operation: Operation) -> Outcome {
    let response = match response {
        Ok(response) => response,
        Err(error) => return classify_error(&error),
    };
    let status = response.status();
    match verdict(status, operation) {
        Verdict::Accept => match response.bytes().await {
            Ok(body) => Outcome::Accepted(Accepted { status, body }),
            Err(error) => classify_error(&error),
        },
        Verdict::Retry => Outcome::Retry {
            cause: Cause::Status(status),
            after: retry_after(response.headers()),
            reason: reason(response).await,
        },
        Verdict::Fatal { abort } => Outcome::Fatal {
            reason: reason(response).await,
            abort,
        },
    }
}

fn classify_error(error: &reqwest::Error) -> Outcome {
    if error.is_builder() {
        return Outcome::Fatal {
            reason: error_chain(error),
            abort: true,
        };
    }
    // Timeouts and resets are how an overloaded endpoint usually shows up.
    let cause = if error.is_timeout() {
        Cause::Timeout
    } else if error.is_connect() {
        Cause::Connect
    } else {
        Cause::Transport
    };
    Outcome::Retry {
        cause,
        reason: error_chain(error),
        after: None,
    }
}

fn verdict(status: StatusCode, operation: Operation) -> Verdict {
    if status.is_success() || operation.accepts(status) {
        Verdict::Accept
    } else if is_retryable(status) {
        Verdict::Retry
    } else {
        Verdict::Fatal {
            abort: operation.aborts_run() && is_fatal(status),
        }
    }
}

fn is_retryable(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            // Under load, Cloud Storage answers 412 although no precondition is sent.
            | StatusCode::PRECONDITION_FAILED
            // 409 FolderAlreadyExists, when concurrent writes create the same parent folder.
            | StatusCode::CONFLICT
    ) || status.is_server_error()
}

/// Whether every other upload would fail the same way, so that the run aborts.
fn is_fatal(status: StatusCode) -> bool {
    // A 404 on an object PUT or a listing means the bucket does not exist.
    matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    )
}

async fn reason(response: reqwest::Response) -> String {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    format!("{status}: {}", body.chars().take(300).collect::<String>())
}

/// reqwest's `Display` omits the underlying cause, which is the informative part.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        chain.push_str(": ");
        chain.push_str(&cause.to_string());
        source = cause.source();
    }
    chain
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdict_depends_on_status_and_operation() {
        struct Case {
            status: StatusCode,
            put: Verdict,
            list: Verdict,
            delete: Verdict,
            list_folders: Verdict,
            delete_folder: Verdict,
        }
        let cases = [
            Case {
                status: StatusCode::OK,
                put: Verdict::Accept,
                list: Verdict::Accept,
                delete: Verdict::Accept,
                list_folders: Verdict::Accept,
                delete_folder: Verdict::Accept,
            },
            Case {
                status: StatusCode::NO_CONTENT,
                put: Verdict::Accept,
                list: Verdict::Accept,
                delete: Verdict::Accept,
                list_folders: Verdict::Accept,
                delete_folder: Verdict::Accept,
            },
            Case {
                status: StatusCode::NOT_FOUND,
                put: Verdict::Fatal { abort: true },
                list: Verdict::Fatal { abort: false },
                delete: Verdict::Accept,
                list_folders: Verdict::Accept,
                delete_folder: Verdict::Accept,
            },
            Case {
                status: StatusCode::PRECONDITION_FAILED,
                put: Verdict::Retry,
                list: Verdict::Retry,
                delete: Verdict::Accept,
                list_folders: Verdict::Retry,
                delete_folder: Verdict::Retry,
            },
            Case {
                status: StatusCode::CONFLICT,
                put: Verdict::Retry,
                list: Verdict::Retry,
                delete: Verdict::Retry,
                list_folders: Verdict::Retry,
                delete_folder: Verdict::Accept,
            },
            Case {
                status: StatusCode::TOO_MANY_REQUESTS,
                put: Verdict::Retry,
                list: Verdict::Retry,
                delete: Verdict::Retry,
                list_folders: Verdict::Retry,
                delete_folder: Verdict::Retry,
            },
            Case {
                status: StatusCode::SERVICE_UNAVAILABLE,
                put: Verdict::Retry,
                list: Verdict::Retry,
                delete: Verdict::Retry,
                list_folders: Verdict::Retry,
                delete_folder: Verdict::Retry,
            },
            Case {
                status: StatusCode::FORBIDDEN,
                put: Verdict::Fatal { abort: true },
                list: Verdict::Fatal { abort: false },
                delete: Verdict::Fatal { abort: true },
                list_folders: Verdict::Fatal { abort: false },
                delete_folder: Verdict::Fatal { abort: true },
            },
            Case {
                status: StatusCode::BAD_REQUEST,
                put: Verdict::Fatal { abort: false },
                list: Verdict::Fatal { abort: false },
                delete: Verdict::Fatal { abort: false },
                list_folders: Verdict::Accept,
                delete_folder: Verdict::Fatal { abort: false },
            },
        ];
        for case in cases {
            for operation in [
                Operation::Put,
                Operation::List,
                Operation::Delete,
                Operation::ListFolders,
                Operation::DeleteFolder,
            ] {
                let expected = match operation {
                    Operation::Put => &case.put,
                    Operation::List => &case.list,
                    Operation::Delete => &case.delete,
                    Operation::ListFolders => &case.list_folders,
                    Operation::DeleteFolder => &case.delete_folder,
                };
                let actual = verdict(case.status, operation);
                assert_eq!(&actual, expected, "{} on {:?}", case.status, operation);
            }
        }
    }

    #[test]
    fn cause_is_displayed_as_in_the_statistics() {
        struct Case {
            cause: Cause,
            expected: &'static str,
        }
        let cases = [
            Case {
                cause: Cause::Timeout,
                expected: "timeout",
            },
            Case {
                cause: Cause::Connect,
                expected: "connect",
            },
            Case {
                cause: Cause::Transport,
                expected: "transport",
            },
            Case {
                cause: Cause::Status(StatusCode::TOO_MANY_REQUESTS),
                expected: "429",
            },
        ];
        for case in cases {
            assert_eq!(case.cause.to_string(), case.expected);
        }
    }

    #[test]
    fn endpoint_must_use_https_unless_loopback() {
        struct Case {
            endpoint: &'static str,
            accepted: bool,
        }
        let cases = [
            Case {
                endpoint: "https://storage.googleapis.com",
                accepted: true,
            },
            Case {
                endpoint: "https://emulator.example:4443",
                accepted: true,
            },
            Case {
                endpoint: "https://127.0.0.1:4443",
                accepted: true,
            },
            Case {
                endpoint: "http://127.0.0.1:4443",
                accepted: true,
            },
            Case {
                endpoint: "http://127.1.2.3",
                accepted: true,
            },
            Case {
                endpoint: "http://localhost:4443",
                accepted: true,
            },
            Case {
                endpoint: "http://[::1]:4443",
                accepted: true,
            },
            Case {
                endpoint: "http://storage.googleapis.com",
                accepted: false,
            },
            Case {
                endpoint: "http://10.0.0.1",
                accepted: false,
            },
            Case {
                endpoint: "http://localhost.example",
                accepted: false,
            },
            Case {
                endpoint: "http://127.0.0.1.example",
                accepted: false,
            },
            Case {
                endpoint: "http://[2001:db8::1]",
                accepted: false,
            },
            Case {
                endpoint: "ftp://localhost",
                accepted: false,
            },
        ];
        for case in cases {
            let url = Url::parse(case.endpoint).unwrap();
            assert_eq!(
                check_scheme(&url).is_ok(),
                case.accepted,
                "{}",
                case.endpoint
            );
        }
    }

    #[test]
    fn object_url_encodes_segments() {
        struct Case {
            name: &'static str,
            endpoint: &'static str,
            prefix: &'static str,
            key: &'static str,
            /// `None` when the name must be rejected.
            expected: Option<&'static str>,
        }
        let cases = [
            Case {
                name: "nested prefix",
                endpoint: "https://storage.googleapis.com",
                prefix: "deployments/1",
                key: "en-us/index.html",
                expected: Some(
                    "https://storage.googleapis.com/bucket/deployments/1/en-us/index.html",
                ),
            },
            Case {
                name: "empty prefix and trailing slash",
                endpoint: "http://localhost:4443/",
                prefix: "",
                key: "robots.txt",
                expected: Some("http://localhost:4443/bucket/robots.txt"),
            },
            Case {
                name: "reserved characters",
                endpoint: "https://storage.googleapis.com",
                prefix: "fred",
                key: "docs/a b/what?/#x.json",
                expected: Some(
                    "https://storage.googleapis.com/bucket/fred/docs/a%20b/what%3F/%23x.json",
                ),
            },
            Case {
                name: "endpoint with a path",
                endpoint: "http://localhost:4443/storage/",
                prefix: "p",
                key: "a.txt",
                expected: Some("http://localhost:4443/storage/bucket/p/a.txt"),
            },
            Case {
                name: "backslash",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a\\b.txt",
                expected: Some("http://localhost:4443/bucket/a%5Cb.txt"),
            },
            Case {
                name: "percent-encoded dot",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "%2e/a.txt",
                expected: Some("http://localhost:4443/bucket/%252e/a.txt"),
            },
            Case {
                name: "Unicode",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "caf\u{e9}.txt",
                expected: Some("http://localhost:4443/bucket/caf%C3%A9.txt"),
            },
            Case {
                name: "doubled slash in prefix",
                endpoint: "http://localhost:4443",
                prefix: "a//b",
                key: "a.txt",
                expected: None,
            },
            Case {
                name: "leading slash in prefix",
                endpoint: "http://localhost:4443",
                prefix: "/a",
                key: "a.txt",
                expected: None,
            },
            Case {
                name: "trailing slash in prefix",
                endpoint: "http://localhost:4443",
                prefix: "a/",
                key: "a.txt",
                expected: None,
            },
            Case {
                name: "tab",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a\tb.txt",
                expected: None,
            },
            Case {
                name: "line feed",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a\nb.txt",
                expected: None,
            },
            Case {
                name: "carriage return",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a\rb.txt",
                expected: None,
            },
            Case {
                name: "dot segment",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a/./b.txt",
                expected: None,
            },
            Case {
                name: "dot-dot segment",
                endpoint: "http://localhost:4443",
                prefix: "",
                key: "a/../b.txt",
                expected: None,
            },
        ];
        for case in cases {
            let base = Url::parse(case.endpoint).unwrap();
            let url = object_url(&base, "bucket", case.prefix, case.key);
            assert_eq!(
                url.as_ref().ok().map(Url::as_str),
                case.expected,
                "{}",
                case.name
            );
        }
    }
}
