use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::header::HeaderValue;

use crate::limiter::Bounds;
use crate::order::Order;

#[doc(hidden)]
pub const DEFAULT_ENDPOINT: &str = "https://storage.googleapis.com";

#[doc(hidden)]
/// `Content-Encoding` to store compressible files with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    /// Level 1-9.
    Gzip(u32),
    /// Level 1-22.
    Zstd(i32),
}

#[doc(hidden)]
/// Deletes objects under the destination prefix that the upload did not write.
#[derive(Clone, Debug, Default)]
pub struct Obsolete {
    /// Prefixes relative to the destination whose objects are never deleted.
    pub keep: Vec<String>,
    /// Only report what would be deleted.
    pub dry_run: bool,
}

/// OAuth access token, kept out of `Debug` output.
#[doc(hidden)]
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

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Config {
    pub source: PathBuf,
    pub bucket: String,
    pub prefix: String,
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
    /// Delete obsolete objects after a fully successful upload; needs a non-empty `prefix`.
    pub delete_obsolete: Option<Obsolete>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_is_redacted_in_debug_output() {
        let debug = format!("{:?}", Token::from("ya29.secret"));
        assert_eq!(debug, "Token(<redacted>)");
    }
}
