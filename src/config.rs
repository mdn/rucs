use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::header::HeaderValue;

use crate::limiter::Bounds;
use crate::order::Order;

pub const DEFAULT_ENDPOINT: &str = "https://storage.googleapis.com";

/// `Content-Encoding` to store compressible files with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    /// Level 1-9.
    Gzip(u32),
    /// Level 1-22.
    Zstd(i32),
}

/// Deletes objects under the destination prefix that the upload did not write.
#[derive(Clone, Debug, Default)]
pub struct Obsolete {
    /// Prefixes relative to the destination whose objects are never deleted.
    pub keep: Vec<String>,
    /// Only report what would be deleted.
    pub dry_run: bool,
}

/// A non-empty object name prefix, without leading or trailing `/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prefix(String);

impl Prefix {
    pub fn new(prefix: impl Into<String>) -> Result<Self> {
        let prefix = prefix.into();
        // Uploads and the listing for obsolete objects would resolve these differently.
        if prefix
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
        {
            bail!("destination prefix must not contain empty, `.` or `..` segments");
        }
        Ok(Self(prefix))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Where in the bucket the files go.
#[derive(Clone, Debug)]
pub enum Scope {
    /// The whole bucket, which is too broad to delete obsolete objects from.
    Bucket,
    Prefix {
        prefix: Prefix,
        /// Delete obsolete objects after a fully successful upload.
        delete_obsolete: Option<Obsolete>,
    },
}

/// OAuth access token, kept out of `Debug` output.
#[derive(Clone)]
pub struct Token(String);

impl<T: Into<String>> From<T> for Token {
    fn from(token: T) -> Self {
        Self(token.into())
    }
}

impl Token {
    /// The `Authorization` header value, marked sensitive.
    pub(crate) fn authorization(&self) -> Result<HeaderValue> {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", self.0))
            .context("access token is not a valid HTTP header value")?;
        value.set_sensitive(true);
        Ok(value)
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token(<redacted>)")
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub source: PathBuf,
    pub bucket: String,
    pub scope: Scope,
    pub endpoint: String,
    pub token: Token,
    pub cache_control: Option<String>,
    pub compression: Compression,
    /// Send the CRC32C of each body so Cloud Storage rejects corrupted uploads.
    pub crc32c: bool,
    pub concurrency: Bounds,
    pub order: Order,
    pub max_attempts: u32,
    pub backoff_base: Duration,
    pub timeout: Duration,
    pub stats_interval: Duration,
    pub stats_file: Option<PathBuf>,
}

impl Config {
    /// Empty for the whole bucket.
    pub(crate) fn prefix(&self) -> &str {
        match &self.scope {
            Scope::Bucket => "",
            Scope::Prefix { prefix, .. } => prefix.as_str(),
        }
    }

    pub(crate) fn delete_obsolete(&self) -> Option<(&Prefix, &Obsolete)> {
        match &self.scope {
            Scope::Prefix {
                prefix,
                delete_obsolete: Some(obsolete),
            } => Some((prefix, obsolete)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_has_only_plain_segments() {
        struct Case {
            prefix: &'static str,
            valid: bool,
        }
        let cases = [
            Case {
                prefix: "deployments/1",
                valid: true,
            },
            Case {
                prefix: "",
                valid: false,
            },
            Case {
                prefix: "a/",
                valid: false,
            },
            Case {
                prefix: "a//b",
                valid: false,
            },
            Case {
                prefix: "a/../b",
                valid: false,
            },
            Case {
                prefix: "./a",
                valid: false,
            },
        ];
        for case in cases {
            assert_eq!(
                Prefix::new(case.prefix).is_ok(),
                case.valid,
                "{:?}",
                case.prefix
            );
        }
    }

    #[test]
    fn token_is_redacted_in_debug_output() {
        let debug = format!("{:?}", Token::from("ya29.secret"));
        assert_eq!(debug, "Token(<redacted>)");
    }
}
