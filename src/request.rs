use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::conflicts::{Conflicts, Neighbour};
use crate::limiter::Limiter;
use crate::stats::Stats;

const MAX_BACKOFF: Duration = Duration::from_secs(30);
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
            .pool_max_idle_per_host(config.concurrency.max())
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
    pub(crate) limiter: Arc<Limiter>,
    pub(crate) stats: Arc<Stats>,
    pub(crate) cpu: Semaphore,
    pub(crate) conflicts: Conflicts,
    pub(crate) abort: AtomicBool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Put,
    List,
    Delete,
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
    /// A `409` on a write, with whoever else was recently writing nearby.
    Conflict(Neighbour),
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cause::Timeout => f.write_str("timeout"),
            Cause::Connect => f.write_str("connect"),
            Cause::Transport => f.write_str("transport"),
            Cause::Status(status) => write!(f, "{}", status.as_u16()),
            Cause::Conflict(neighbour) => write!(f, "409 next to {neighbour}"),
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

/// What a status code means for `op`, before the body is read.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Accept,
    Retry,
    Fatal { abort: bool },
}

pub(crate) fn object_url(base: &Url, bucket: &str, prefix: &str, key: &str) -> Result<Url> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
        .pop_if_empty()
        .push(bucket)
        .extend(prefix.split('/').filter(|segment| !segment.is_empty()))
        .extend(key.split('/'));
    Ok(url)
}

/// Sends the request built by `build` until it is accepted, with the shared limiter and backoff.
pub(crate) async fn send(
    shared: &Shared,
    op: Op,
    key: &str,
    build: impl Fn() -> RequestBuilder,
) -> Result<Accepted> {
    let config = &shared.config;
    let mut last_reason = String::new();
    for attempt in 0..config.max_attempts {
        if shared.abort.load(Ordering::Relaxed) {
            bail!("aborted");
        }
        let (outcome, generation) = {
            let permit = shared.limiter.acquire().await;
            if op == Op::Put {
                shared.conflicts.started(key);
            }
            (
                classify(build().send().await, op).await,
                permit.generation(),
            )
        };
        match outcome {
            Outcome::Accepted(accepted) => {
                shared.limiter.on_success();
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
                // Losing a race to create the parent folder is not overload.
                let cause = if op == Op::Put && cause == Cause::Status(StatusCode::CONFLICT) {
                    Cause::Conflict(shared.conflicts.neighbour(key))
                } else {
                    shared.limiter.on_backpressure(generation);
                    cause
                };
                last_reason = reason;
                if attempt + 1 == config.max_attempts {
                    break;
                }
                if shared.stats.retried(&cause.to_string()) {
                    eprintln!("first retry caused by {cause}: {last_reason}");
                }
                let delay = backoff(config, attempt);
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

async fn classify(response: reqwest::Result<reqwest::Response>, op: Op) -> Outcome {
    let response = match response {
        Ok(response) => response,
        Err(error) => return classify_error(&error),
    };
    let status = response.status();
    match verdict(status, op) {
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

fn verdict(status: StatusCode, op: Op) -> Verdict {
    match status {
        status if status.is_success() => Verdict::Accept,
        // A delete wants the object gone, and leaves one alone that was replaced after listing.
        StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED if op == Op::Delete => {
            Verdict::Accept
        }
        // Under load, Cloud Storage answers 412 although no precondition is sent, and
        // 409 FolderAlreadyExists when concurrent writes create the same parent folder.
        StatusCode::REQUEST_TIMEOUT
        | StatusCode::TOO_MANY_REQUESTS
        | StatusCode::PRECONDITION_FAILED
        | StatusCode::CONFLICT => Verdict::Retry,
        status if status.is_server_error() => Verdict::Retry,
        // A 404 on an object PUT or a listing means the bucket does not exist.
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => {
            Verdict::Fatal { abort: true }
        }
        _ => Verdict::Fatal { abort: false },
    }
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: u64 = headers.get(RETRY_AFTER)?.to_str().ok()?.parse().ok()?;
    Some(Duration::from_secs(seconds).min(MAX_BACKOFF))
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

/// Exponential backoff with full jitter.
fn backoff(config: &Config, attempt: u32) -> Duration {
    let ceiling = config
        .backoff_base
        .saturating_mul(2_u32.saturating_pow(attempt))
        .min(MAX_BACKOFF);
    ceiling.mul_f64(fastrand::f64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdict_depends_on_status_and_operation() {
        struct Case {
            status: StatusCode,
            op: Op,
            expected: Verdict,
        }
        let cases = [
            Case {
                status: StatusCode::OK,
                op: Op::Put,
                expected: Verdict::Accept,
            },
            Case {
                status: StatusCode::NO_CONTENT,
                op: Op::Delete,
                expected: Verdict::Accept,
            },
            Case {
                status: StatusCode::NOT_FOUND,
                op: Op::Delete,
                expected: Verdict::Accept,
            },
            Case {
                status: StatusCode::PRECONDITION_FAILED,
                op: Op::Delete,
                expected: Verdict::Accept,
            },
            Case {
                status: StatusCode::PRECONDITION_FAILED,
                op: Op::Put,
                expected: Verdict::Retry,
            },
            Case {
                status: StatusCode::CONFLICT,
                op: Op::Put,
                expected: Verdict::Retry,
            },
            Case {
                status: StatusCode::TOO_MANY_REQUESTS,
                op: Op::List,
                expected: Verdict::Retry,
            },
            Case {
                status: StatusCode::SERVICE_UNAVAILABLE,
                op: Op::Delete,
                expected: Verdict::Retry,
            },
            Case {
                status: StatusCode::NOT_FOUND,
                op: Op::Put,
                expected: Verdict::Fatal { abort: true },
            },
            Case {
                status: StatusCode::FORBIDDEN,
                op: Op::List,
                expected: Verdict::Fatal { abort: true },
            },
            Case {
                status: StatusCode::BAD_REQUEST,
                op: Op::Put,
                expected: Verdict::Fatal { abort: false },
            },
        ];
        for case in cases {
            let actual = verdict(case.status, case.op);
            assert_eq!(actual, case.expected, "{} on {:?}", case.status, case.op);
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
                cause: Cause::Status(StatusCode::TOO_MANY_REQUESTS),
                expected: "429",
            },
            Case {
                cause: Cause::Conflict(Neighbour::Sibling),
                expected: "409 next to sibling",
            },
        ];
        for case in cases {
            assert_eq!(case.cause.to_string(), case.expected);
        }
    }

    #[test]
    fn object_url_encodes_segments() {
        struct Case {
            name: &'static str,
            endpoint: &'static str,
            prefix: &'static str,
            key: &'static str,
            expected: &'static str,
        }
        let cases = [
            Case {
                name: "nested prefix",
                endpoint: "https://storage.googleapis.com",
                prefix: "deployments/1",
                key: "en-us/index.html",
                expected: "https://storage.googleapis.com/bucket/deployments/1/en-us/index.html",
            },
            Case {
                name: "empty prefix and trailing slash",
                endpoint: "http://localhost:4443/",
                prefix: "",
                key: "robots.txt",
                expected: "http://localhost:4443/bucket/robots.txt",
            },
            Case {
                name: "reserved characters",
                endpoint: "https://storage.googleapis.com",
                prefix: "fred/",
                key: "docs/a b/what?/#x.json",
                expected: "https://storage.googleapis.com/bucket/fred/docs/a%20b/what%3F/%23x.json",
            },
        ];
        for case in cases {
            let base = Url::parse(case.endpoint).unwrap();
            let url = object_url(&base, "bucket", case.prefix, case.key).unwrap();
            assert_eq!(url.as_str(), case.expected, "{}", case.name);
        }
    }
}
