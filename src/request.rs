use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use reqwest::header::RETRY_AFTER;
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::conflicts::Conflicts;
use crate::limiter::Limiter;
use crate::stats::Stats;

const MAX_BACKOFF: Duration = Duration::from_secs(30);
pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) base_url: Url,
    pub(crate) client: Client,
    pub(crate) limiter: Arc<Limiter>,
    pub(crate) stats: Arc<Stats>,
    pub(crate) cpu: Semaphore,
    pub(crate) conflicts: Conflicts,
    pub(crate) abort: AtomicBool,
}

impl Shared {
    /// Starts an authorized request.
    pub(crate) fn request(&self, method: Method, url: Url) -> RequestBuilder {
        self.client
            .request(method, url)
            .bearer_auth(&self.config.token.0)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Put,
    List,
    Delete,
}

enum Outcome {
    Done(Bytes),
    /// A delete whose generation precondition failed: the object was replaced after listing.
    Changed,
    Retry {
        /// Status code or kind of transport error, for the retry statistics.
        cause: String,
        reason: String,
        after: Option<Duration>,
    },
    Fatal {
        reason: String,
        abort: bool,
    },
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

pub(crate) enum Sent {
    Done(Bytes),
    Changed,
}

/// Sends the request built by `build` until it is accepted, with the shared limiter and backoff.
pub(crate) async fn send(
    shared: &Shared,
    op: Op,
    key: &str,
    build: impl Fn() -> RequestBuilder,
) -> Result<Sent> {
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
            Outcome::Done(body) => {
                shared.limiter.on_success();
                return Ok(Sent::Done(body));
            }
            Outcome::Changed => {
                shared.limiter.on_success();
                return Ok(Sent::Changed);
            }
            Outcome::Fatal { reason, abort } => {
                if abort {
                    shared.abort.store(true, Ordering::Relaxed);
                }
                bail!(reason);
            }
            Outcome::Retry {
                mut cause,
                reason,
                after,
            } => {
                let conflict = cause == "409" && op == Op::Put;
                if conflict {
                    cause = format!("409 next to {}", shared.conflicts.neighbour(key));
                }
                // Losing a race to create the parent folder is not overload.
                if !conflict {
                    shared.limiter.on_backpressure(generation);
                }
                if attempt + 1 < config.max_attempts && shared.stats.retried(&cause) {
                    eprintln!("first retry caused by {cause}: {reason}");
                }
                last_reason = reason;
                if attempt + 1 < config.max_attempts {
                    let delay = backoff(config, attempt);
                    // A `Retry-After: 0` must not defeat the backoff.
                    tokio::time::sleep(after.map_or(delay, |after| after.max(delay))).await;
                }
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
        // Timeouts and resets are how an overloaded endpoint usually shows up.
        Err(error) => {
            if error.is_builder() {
                return Outcome::Fatal {
                    reason: error_chain(&error),
                    abort: true,
                };
            }
            let cause = if error.is_timeout() {
                "timeout"
            } else if error.is_connect() {
                "connect"
            } else {
                "transport"
            };
            return Outcome::Retry {
                cause: cause.to_owned(),
                reason: error_chain(&error),
                after: None,
            };
        }
    };
    let status = response.status();
    if status.is_success() {
        return match response.bytes().await {
            Ok(body) => Outcome::Done(body),
            Err(error) => Outcome::Retry {
                cause: "transport".to_owned(),
                reason: error_chain(&error),
                after: None,
            },
        };
    }
    let after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(|seconds: u64| Duration::from_secs(seconds).min(MAX_BACKOFF));
    let body = response.text().await.unwrap_or_default();
    let reason = format!("{status}: {}", body.chars().take(300).collect::<String>());
    match status {
        // Already gone, which is what a delete wants.
        StatusCode::NOT_FOUND if op == Op::Delete => Outcome::Done(Bytes::new()),
        StatusCode::PRECONDITION_FAILED if op == Op::Delete => Outcome::Changed,
        // Under load, Cloud Storage answers 412 although no precondition is sent, and
        // 409 FolderAlreadyExists when concurrent writes create the same parent folder.
        StatusCode::REQUEST_TIMEOUT
        | StatusCode::TOO_MANY_REQUESTS
        | StatusCode::PRECONDITION_FAILED
        | StatusCode::CONFLICT => Outcome::Retry {
            cause: status.as_u16().to_string(),
            reason,
            after,
        },
        status if status.is_server_error() => Outcome::Retry {
            cause: status.as_u16().to_string(),
            reason,
            after,
        },
        // A 404 on an object PUT or a listing means the bucket does not exist.
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => {
            Outcome::Fatal {
                reason,
                abort: true,
            }
        }
        _ => Outcome::Fatal {
            reason,
            abort: false,
        },
    }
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
