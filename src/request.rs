use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::config::Config;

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
            .pool_max_idle_per_host(config.concurrency)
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
    pub(crate) cpu: Semaphore,
    pub(crate) abort: AtomicBool,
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

/// Sends `request`, and aborts the run on a status that would repeat for every object.
pub(crate) async fn send(shared: &Shared, request: RequestBuilder) -> Result<()> {
    if shared.abort.load(Ordering::Relaxed) {
        bail!("aborted");
    }
    let response = request
        .send()
        .await
        .map_err(|error| anyhow!(error_chain(&error)))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    // A 404 on an object PUT means the bucket does not exist.
    if matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ) {
        shared.abort.store(true, Ordering::Relaxed);
    }
    bail!(reason(response).await)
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
