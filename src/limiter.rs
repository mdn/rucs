use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use tokio::sync::Semaphore;

/// Concurrency limits with `1 <= min <= start <= max`.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    start: usize,
    min: usize,
    max: usize,
}

impl Bounds {
    /// Clamps `start` to at least `min` and at most `max`.
    pub fn new(start: usize, min: usize, max: usize) -> Result<Self> {
        if min == 0 {
            bail!("--min-concurrency must be at least 1");
        }
        if min > max {
            bail!("--min-concurrency ({min}) must not exceed --max-concurrency ({max})");
        }
        Ok(Self {
            start: start.clamp(min, max),
            min,
            max,
        })
    }

    pub fn max(&self) -> usize {
        self.max
    }
}

/// Adaptive concurrency limit: grows while requests succeed, shrinks on backpressure.
pub struct Limiter {
    semaphore: Semaphore,
    state: Mutex<State>,
    bounds: Bounds,
    cut_interval: Duration,
    limit: AtomicUsize,
    generation: AtomicU64,
    in_flight: AtomicUsize,
    decreases: AtomicU64,
}

struct State {
    limit: usize,
    /// Permits still to be withdrawn after a decrease, collected as requests finish.
    debt: usize,
    successes: usize,
    /// Limit at which backpressure last set in.
    ceiling: Option<usize>,
    last_cut: Option<Instant>,
}

pub struct Permit {
    limiter: Arc<Limiter>,
    generation: u64,
}

impl Limiter {
    pub fn new(bounds: Bounds, cut_interval: Duration) -> Arc<Self> {
        let start = bounds.start;
        Arc::new(Self {
            semaphore: Semaphore::new(start),
            state: Mutex::new(State {
                limit: start,
                debt: 0,
                successes: 0,
                ceiling: None,
                last_cut: None,
            }),
            bounds,
            cut_interval,
            limit: AtomicUsize::new(start),
            generation: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            decreases: AtomicU64::new(0),
        })
    }

    pub async fn acquire(self: &Arc<Self>) -> Permit {
        self.semaphore
            .acquire()
            .await
            .expect("semaphore is never closed")
            .forget();
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        Permit {
            limiter: Arc::clone(self),
            generation: self.generation.load(Ordering::Relaxed),
        }
    }

    /// Grows the limit once a full window of requests has succeeded: by 1/8
    /// while well below the last ceiling, by 1/64 when probing near or beyond it.
    pub fn on_success(&self) {
        let mut state = self.state.lock().unwrap();
        state.successes += 1;
        if state.successes < state.limit || state.limit >= self.bounds.max {
            return;
        }
        state.successes = 0;
        let limit = state.limit;
        let knee = state.ceiling.map(|ceiling| ceiling * 9 / 10);
        let step = match knee {
            Some(knee) if limit >= knee => limit / 64,
            Some(knee) => (limit / 8).min(knee - limit),
            None => limit / 8,
        };
        let step = step.max(1).min(self.bounds.max - limit);
        state.limit += step;
        let repaid = step.min(state.debt);
        state.debt -= repaid;
        self.semaphore.add_permits(step - repaid);
        self.limit.store(state.limit, Ordering::Relaxed);
    }

    /// Cuts the limit to 3/4, once per episode: failures of requests that started
    /// before the last cut, or that follow it within the cut interval, belong to
    /// the same one. A throttled bucket keeps rejecting for a few seconds
    /// whatever the request rate.
    pub fn on_backpressure(&self, generation: u64) {
        let mut state = self.state.lock().unwrap();
        // Growth needs a full window without errors, stale ones included.
        state.successes = 0;
        if generation < self.generation.load(Ordering::Relaxed) {
            return;
        }
        let now = Instant::now();
        if state
            .last_cut
            .is_some_and(|last| now.duration_since(last) < self.cut_interval)
        {
            return;
        }
        state.last_cut = Some(now);
        self.generation.fetch_add(1, Ordering::Relaxed);
        state.ceiling = Some(state.limit);
        let target = (state.limit * 3 / 4).max(self.bounds.min);
        state.debt += state.limit - target;
        state.limit = target;
        while state.debt > 0 {
            match self.semaphore.try_acquire() {
                Ok(permit) => {
                    permit.forget();
                    state.debt -= 1;
                }
                Err(_) => break,
            }
        }
        self.limit.store(target, Ordering::Relaxed);
        self.decreases.fetch_add(1, Ordering::Relaxed);
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Relaxed)
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    pub fn decreases(&self) -> u64 {
        self.decreases.load(Ordering::Relaxed)
    }
}

impl Permit {
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let limiter = &self.limiter;
        limiter.in_flight.fetch_sub(1, Ordering::Relaxed);
        let mut state = limiter.state.lock().unwrap();
        if state.debt > 0 {
            state.debt -= 1;
        } else {
            limiter.semaphore.add_permits(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(start: usize, min: usize, max: usize) -> Arc<Limiter> {
        Limiter::new(Bounds::new(start, min, max).unwrap(), Duration::ZERO)
    }

    fn succeed(limiter: &Limiter, count: usize) {
        for _ in 0..count {
            limiter.on_success();
        }
    }

    #[test]
    fn bounds_clamp_start_and_reject_inverted_limits() {
        struct Case {
            name: &'static str,
            bounds: (usize, usize, usize),
            expected: Option<usize>,
        }
        let cases = [
            Case {
                name: "start within limits",
                bounds: (16, 4, 64),
                expected: Some(16),
            },
            Case {
                name: "start above max",
                bounds: (128, 4, 64),
                expected: Some(64),
            },
            Case {
                name: "start below min",
                bounds: (1, 4, 64),
                expected: Some(4),
            },
            Case {
                name: "min above max",
                bounds: (16, 9, 8),
                expected: None,
            },
            Case {
                name: "zero min",
                bounds: (16, 0, 8),
                expected: None,
            },
        ];
        for case in cases {
            let (start, min, max) = case.bounds;
            let actual = Bounds::new(start, min, max).ok().map(|bounds| bounds.start);
            assert_eq!(actual, case.expected, "{}", case.name);
        }
    }

    #[test]
    fn limit_follows_successes_and_backpressure() {
        struct Case {
            name: &'static str,
            bounds: (usize, usize, usize),
            successes: usize,
            backpressure: usize,
            expected: usize,
        }
        let cases = [
            Case {
                name: "unchanged below a full window",
                bounds: (16, 4, 64),
                successes: 15,
                backpressure: 0,
                expected: 16,
            },
            Case {
                name: "grows by 1/8 after a full window",
                bounds: (16, 4, 64),
                successes: 16,
                backpressure: 0,
                expected: 18,
            },
            Case {
                name: "capped at max",
                bounds: (60, 4, 64),
                successes: 1000,
                backpressure: 0,
                expected: 64,
            },
            Case {
                name: "cut to 3/4 on backpressure",
                bounds: (16, 4, 64),
                successes: 0,
                backpressure: 1,
                expected: 12,
            },
            Case {
                name: "floored at min",
                bounds: (16, 4, 64),
                successes: 0,
                backpressure: 8,
                expected: 4,
            },
        ];
        for case in cases {
            let (start, min, max) = case.bounds;
            let limiter = limiter(start, min, max);
            succeed(&limiter, case.successes);
            for _ in 0..case.backpressure {
                limiter.on_backpressure(limiter.generation());
            }
            assert_eq!(limiter.limit(), case.expected, "{}", case.name);
        }
    }

    #[test]
    fn failures_from_before_a_cut_do_not_cut_again() {
        let limiter = limiter(64, 1, 64);
        let generation = limiter.generation();
        for _ in 0..10 {
            limiter.on_backpressure(generation);
        }
        assert_eq!(limiter.limit(), 48);
        assert_eq!(limiter.decreases(), 1);

        limiter.on_backpressure(limiter.generation());
        assert_eq!(limiter.limit(), 36);
    }

    #[test]
    fn failures_right_after_a_cut_do_not_cut_again() {
        let limiter = Limiter::new(Bounds::new(64, 1, 64).unwrap(), Duration::from_secs(60));
        for _ in 0..10 {
            limiter.on_backpressure(limiter.generation());
        }
        assert_eq!(limiter.limit(), 48);
        assert_eq!(limiter.decreases(), 1);
    }

    #[test]
    fn growth_slows_near_the_last_ceiling() {
        let limiter = limiter(64, 1, 1024);
        limiter.on_backpressure(limiter.generation());
        assert_eq!(limiter.limit(), 48);

        // Fast up to 90% of the ceiling of 64, then one step of 1/64 per window.
        for expected in [54, 57, 58, 59] {
            succeed(&limiter, limiter.limit());
            assert_eq!(limiter.limit(), expected);
        }
    }

    #[tokio::test]
    async fn decrease_withdraws_permits_held_by_in_flight_requests() {
        let limiter = limiter(4, 1, 8);
        let mut permits = Vec::new();
        for _ in 0..4 {
            permits.push(limiter.acquire().await);
        }
        limiter.on_backpressure(permits[0].generation());
        assert_eq!(limiter.limit(), 3);

        permits.truncate(1);
        assert_eq!(limiter.in_flight(), 1);
        assert_eq!(limiter.semaphore.available_permits(), 2);
    }

    fn debt(limiter: &Limiter) -> usize {
        limiter.state.lock().unwrap().debt
    }

    fn available(limiter: &Limiter) -> usize {
        limiter.semaphore.available_permits()
    }

    async fn acquire_all(limiter: &Arc<Limiter>, count: usize) -> Vec<Permit> {
        let mut permits = Vec::new();
        for _ in 0..count {
            permits.push(limiter.acquire().await);
        }
        permits
    }

    /// Permits held by requests plus idle ones exceed the limit by exactly the debt,
    /// and idle permits only exist once the debt is paid.
    fn assert_invariant(limiter: &Limiter, context: &str) {
        let state = limiter.state.lock().unwrap();
        let available = limiter.semaphore.available_permits();
        assert_eq!(
            available + limiter.in_flight(),
            state.limit + state.debt,
            "{context}: available + in_flight == limit + debt"
        );
        assert_eq!(state.limit, limiter.limit(), "{context}: limit mirrors");
        if state.debt > 0 {
            assert_eq!(available, 0, "{context}: debt implies no idle permits");
        }
    }

    /// Drops the permits one by one, then checks that the debt is fully paid.
    fn drop_all(limiter: &Limiter, permits: Vec<Permit>, context: &str) {
        for permit in permits {
            drop(permit);
            assert_invariant(limiter, context);
        }
        assert_eq!(limiter.in_flight(), 0, "{context}");
        assert_eq!(debt(limiter), 0, "{context}");
        assert_eq!(available(limiter), limiter.limit(), "{context}");
    }

    #[tokio::test]
    async fn cut_collects_idle_permits_and_defers_the_rest() {
        struct Case {
            name: &'static str,
            bounds: (usize, usize, usize),
            held: usize,
            cuts: usize,
            limit: usize,
            debt: usize,
            available: usize,
        }
        let cases = [
            Case {
                name: "all idle: collected immediately",
                bounds: (16, 1, 64),
                held: 0,
                cuts: 1,
                limit: 12,
                debt: 0,
                available: 12,
            },
            Case {
                name: "all in flight: nothing to collect",
                bounds: (16, 1, 64),
                held: 16,
                cuts: 1,
                limit: 12,
                debt: 4,
                available: 0,
            },
            Case {
                name: "mixed, idle covers the cut",
                bounds: (16, 1, 64),
                held: 10,
                cuts: 1,
                limit: 12,
                debt: 0,
                available: 2,
            },
            Case {
                name: "mixed, idle covers part of the cut",
                bounds: (16, 1, 64),
                held: 14,
                cuts: 1,
                limit: 12,
                debt: 2,
                available: 0,
            },
            Case {
                name: "repeated cuts accumulate debt",
                bounds: (16, 1, 64),
                held: 16,
                cuts: 3,
                limit: 6,
                debt: 10,
                available: 0,
            },
            Case {
                name: "repeated cuts stop at min",
                bounds: (16, 4, 64),
                held: 16,
                cuts: 6,
                limit: 4,
                debt: 12,
                available: 0,
            },
            Case {
                name: "repeated cuts while idle stop at min",
                bounds: (16, 4, 64),
                held: 0,
                cuts: 6,
                limit: 4,
                debt: 0,
                available: 4,
            },
            Case {
                name: "repeated cuts, mixed",
                bounds: (16, 1, 64),
                held: 8,
                cuts: 2,
                limit: 9,
                debt: 0,
                available: 1,
            },
        ];
        for case in cases {
            let (start, min, max) = case.bounds;
            let limiter = limiter(start, min, max);
            let permits = acquire_all(&limiter, case.held).await;
            for _ in 0..case.cuts {
                limiter.on_backpressure(limiter.generation());
            }
            assert_eq!(limiter.limit(), case.limit, "{}: limit", case.name);
            assert_eq!(debt(&limiter), case.debt, "{}: debt", case.name);
            assert_eq!(available(&limiter), case.available, "{}: idle", case.name);
            assert_invariant(&limiter, case.name);

            drop_all(&limiter, permits, case.name);
        }
    }

    #[tokio::test]
    async fn dropped_permits_pay_the_debt_before_returning() {
        let limiter = limiter(16, 1, 64);
        let mut permits = acquire_all(&limiter, 16).await;
        limiter.on_backpressure(limiter.generation());
        assert_eq!(debt(&limiter), 4);

        for remaining_debt in [3, 2, 1, 0] {
            permits.pop();
            assert_eq!(debt(&limiter), remaining_debt);
            assert_eq!(available(&limiter), 0);
            assert_invariant(&limiter, "paying debt");
        }

        permits.pop();
        assert_eq!(available(&limiter), 1);
        assert_invariant(&limiter, "first permit returned");

        drop_all(&limiter, permits, "all dropped");
    }

    #[tokio::test]
    async fn growth_repays_debt_before_adding_permits() {
        struct Case {
            name: &'static str,
            start: usize,
            dropped_before_growth: usize,
            debt_before: usize,
            limit: usize,
            debt: usize,
            available: usize,
        }
        // Growth after a cut is at most 1/8 of the cut limit, so it only exceeds
        // the debt (1/4 of the old limit) after in-flight requests have paid some.
        let cases = [
            Case {
                name: "step below debt",
                start: 64,
                dropped_before_growth: 0,
                debt_before: 16,
                limit: 54,
                debt: 10,
                available: 0,
            },
            Case {
                name: "step equal to debt",
                start: 4,
                dropped_before_growth: 0,
                debt_before: 1,
                limit: 4,
                debt: 0,
                available: 0,
            },
            Case {
                name: "step above debt after partial payment",
                start: 64,
                dropped_before_growth: 12,
                debt_before: 4,
                limit: 54,
                debt: 0,
                available: 2,
            },
        ];
        for case in cases {
            let limiter = limiter(case.start, 1, 1024);
            let mut permits = acquire_all(&limiter, case.start).await;
            limiter.on_backpressure(limiter.generation());
            permits.truncate(permits.len() - case.dropped_before_growth);
            assert_eq!(
                debt(&limiter),
                case.debt_before,
                "{}: debt before",
                case.name
            );
            assert_invariant(&limiter, case.name);

            succeed(&limiter, limiter.limit());
            assert_eq!(limiter.limit(), case.limit, "{}: limit", case.name);
            assert_eq!(debt(&limiter), case.debt, "{}: debt", case.name);
            assert_eq!(available(&limiter), case.available, "{}: idle", case.name);
            assert_invariant(&limiter, case.name);

            drop_all(&limiter, permits, case.name);
        }
    }
}
