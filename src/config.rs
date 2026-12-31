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

/// Deletes objects under the destination prefix, or in the whole bucket, that the upload did not write.
#[derive(Clone, Debug, Default)]
pub struct DeleteUnmatched {
    /// Prefixes relative to the destination whose objects are never deleted.
    pub keep: Vec<Prefix>,
}

/// A non-empty object name prefix, without leading or trailing `/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prefix(String);

impl Prefix {
    pub fn new(prefix: impl Into<String>) -> Result<Self> {
        let prefix = prefix.into();
        // Reject segments that resolve differently when uploading vs listing
        if prefix
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
        {
            bail!("prefix must not contain empty, `.` or `..` segments");
        }
        Ok(Self(prefix))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A bucket and where in it the files go.
#[derive(Clone, Debug)]
pub struct Target {
    pub bucket: String,
    /// Object name prefix without leading or trailing `/`; empty for the whole bucket.
    pub prefix: String,
    /// Delete the objects under the prefix that were not uploaded, after a fully successful upload.
    pub delete_unmatched: Option<DeleteUnmatched>,
}

impl Target {
    /// Whether objects written to one could also belong to the other.
    pub fn overlaps(&self, other: &Target) -> bool {
        let below = |a: &str, b: &str| {
            a.strip_prefix(b)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        };
        self.bucket == other.bucket
            && (self.prefix.is_empty()
                || other.prefix.is_empty()
                || below(&self.prefix, &other.prefix)
                || below(&other.prefix, &self.prefix))
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.prefix.as_str() {
            "" => write!(f, "gs://{}", self.bucket),
            prefix => write!(f, "gs://{}/{prefix}", self.bucket),
        }
    }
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

/// What to upload.
#[derive(Clone, Debug)]
pub enum Source {
    /// Every file below a directory, named by its relative path.
    Directory(PathBuf),
    /// Files with their object names, relative to the destination.
    Files(Vec<(PathBuf, String)>),
}

#[derive(Clone, Debug)]
pub struct Config {
    pub source: Source,
    /// Every file goes to each of them; none may overlap another.
    pub targets: Vec<Target>,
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
    /// Upload and delete nothing; only report what would be.
    pub dry_run: bool,
    /// List the destination first, and skip files whose object has the same size, CRC32C and metadata.
    pub skip_unchanged: bool,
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
    fn targets_overlap_in_the_same_bucket_at_segment_boundaries() {
        struct Case {
            a: (&'static str, &'static str),
            b: (&'static str, &'static str),
            expected: bool,
        }
        let cases = [
            Case {
                a: ("one", "fred"),
                b: ("two", "fred"),
                expected: false,
            },
            Case {
                a: ("one", "fred"),
                b: ("one", "fred"),
                expected: true,
            },
            Case {
                a: ("one", "fred"),
                b: ("one", "fred/static"),
                expected: true,
            },
            Case {
                a: ("one", "fred"),
                b: ("one", "fred-old"),
                expected: false,
            },
            Case {
                a: ("one", ""),
                b: ("one", "fred"),
                expected: true,
            },
            Case {
                a: ("one", ""),
                b: ("two", ""),
                expected: false,
            },
        ];
        let target = |(bucket, prefix): (&str, &str)| Target {
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
            delete_unmatched: None,
        };
        for case in cases {
            let (a, b) = (target(case.a), target(case.b));
            assert_eq!(a.overlaps(&b), case.expected, "{a} and {b}");
            assert_eq!(b.overlaps(&a), case.expected, "{b} and {a}");
        }
    }

    #[test]
    fn token_is_redacted_in_debug_output() {
        let debug = format!("{:?}", Token::from("ya29.secret"));
        assert_eq!(debug, "Token(<redacted>)");
    }
}
