use std::time::Duration;

use reqwest::header::{HeaderMap, RETRY_AFTER};

/// Ceiling of the first retry's delay, doubled with every further attempt.
pub const DEFAULT_BACKOFF_BASE: Duration = Duration::from_millis(500);

/// Upper bound of every delay, also of a server's `Retry-After`.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A random delay up to `base * 2^attempt` ("full jitter"), so that throttled requests spread out.
pub(crate) fn backoff(base: Duration, attempt: u32) -> Duration {
    let ceiling = base
        .saturating_mul(2_u32.saturating_pow(attempt))
        .min(MAX_BACKOFF);
    ceiling.mul_f64(fastrand::f64())
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: u64 = headers.get(RETRY_AFTER)?.to_str().ok()?.parse().ok()?;
    Some(Duration::from_secs(seconds).min(MAX_BACKOFF))
}
