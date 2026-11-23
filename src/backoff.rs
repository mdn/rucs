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

#[cfg(test)]
mod tests {
    use reqwest::header::HeaderValue;

    use super::*;

    #[test]
    fn backoff_grows_with_attempt_up_to_maximum() {
        struct Case {
            name: &'static str,
            base: Duration,
            attempt: u32,
            ceiling: Duration,
        }
        let ms = Duration::from_millis;
        let cases = [
            Case {
                name: "first attempt",
                base: ms(500),
                attempt: 0,
                ceiling: ms(500),
            },
            Case {
                name: "third attempt",
                base: ms(500),
                attempt: 3,
                ceiling: ms(4000),
            },
            Case {
                name: "small base",
                base: ms(5),
                attempt: 2,
                ceiling: ms(20),
            },
            Case {
                name: "capped",
                base: ms(500),
                attempt: 10,
                ceiling: MAX_BACKOFF,
            },
            Case {
                name: "huge attempt does not overflow",
                base: ms(500),
                attempt: u32::MAX,
                ceiling: MAX_BACKOFF,
            },
        ];
        for case in cases {
            let samples: Vec<Duration> = (0..1000)
                .map(|_| backoff(case.base, case.attempt))
                .collect();
            let max = samples.iter().max().unwrap();
            assert!(*max <= case.ceiling, "{}: {max:?}", case.name);
            // All 1000 samples fall below half the ceiling with probability 2^-1000.
            assert!(*max >= case.ceiling / 2, "{}: {max:?}", case.name);
        }
    }

    #[test]
    fn retry_after_is_parsed_and_capped() {
        struct Case {
            name: &'static str,
            header: Option<&'static str>,
            expected: Option<Duration>,
        }
        let cases = [
            Case {
                name: "seconds",
                header: Some("7"),
                expected: Some(Duration::from_secs(7)),
            },
            Case {
                name: "zero",
                header: Some("0"),
                expected: Some(Duration::ZERO),
            },
            Case {
                name: "capped",
                header: Some("3600"),
                expected: Some(MAX_BACKOFF),
            },
            Case {
                name: "http date",
                header: Some("Wed, 21 Oct 2026 07:28:00 GMT"),
                expected: None,
            },
            Case {
                name: "garbage",
                header: Some("soon"),
                expected: None,
            },
            Case {
                name: "negative",
                header: Some("-1"),
                expected: None,
            },
            Case {
                name: "missing",
                header: None,
                expected: None,
            },
        ];
        for case in cases {
            let mut headers = HeaderMap::new();
            if let Some(value) = case.header {
                headers.insert(RETRY_AFTER, HeaderValue::from_static(value));
            }
            assert_eq!(retry_after(&headers), case.expected, "{}", case.name);
        }
    }
}
