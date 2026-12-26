use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::{Result, anyhow};
use tokio::task::{JoinError, JoinSet};

use crate::request::Shared;

const MAX_REPORTED_FAILURES: usize = 20;

pub(crate) struct Finished<R> {
    pub(crate) done: Vec<R>,
    pub(crate) failures: Vec<anyhow::Error>,
}

impl<R> Finished<R> {
    fn record(&mut self, joined: Result<Result<R>, JoinError>) {
        match joined {
            Ok(Ok(result)) => self.done.push(result),
            Ok(Err(error)) => self.failures.push(error),
            Err(error) => self.failures.push(anyhow!(error)),
        }
    }

    /// Fails with `summary` and the first failures, if there are any.
    pub(crate) fn into_result(self, summary: impl FnOnce(usize) -> String) -> Result<Vec<R>> {
        let (done, result) = self.partition(summary);
        result.map(|()| done)
    }

    /// The results, and a failure with `summary` and the first failures, if there are any.
    pub(crate) fn partition(self, summary: impl FnOnce(usize) -> String) -> (Vec<R>, Result<()>) {
        if self.failures.is_empty() {
            return (self.done, Ok(()));
        }
        let shown = self
            .failures
            .iter()
            .take(MAX_REPORTED_FAILURES)
            .map(|error| format!("  {error:#}"))
            .collect::<Vec<_>>()
            .join("\n");
        let failure = anyhow!("{}:\n{shown}", summary(self.failures.len()));
        (self.done, Err(failure))
    }
}

/// Runs `job` for each item as a task, until the items run out or the run is aborted.
///
/// The tasks are bounded by the limit of `target`, or by the lowest limit if they write to every target.
pub(crate) async fn run_all<T, R, Job>(
    shared: &Arc<Shared>,
    target: Option<usize>,
    items: impl IntoIterator<Item = T>,
    job: impl Fn(Arc<Shared>, T) -> Job,
) -> Finished<R>
where
    Job: Future<Output = Result<R>> + Send + 'static,
    R: Send + 'static,
{
    let mut finished = Finished {
        done: Vec::new(),
        failures: Vec::new(),
    };
    let limit = || match target {
        Some(target) => shared.limiters[target].limit(),
        None => shared
            .limiters
            .iter()
            .map(|limiter| limiter.limit())
            .min()
            .unwrap_or(1),
    };
    let mut tasks = JoinSet::new();
    for item in items {
        // Tasks buffer their payload before acquiring a permit, so bound them by the current limit.
        while tasks.len() >= limit() * 2 {
            if let Some(joined) = tasks.join_next().await {
                finished.record(joined);
            }
        }
        if shared.abort.load(Ordering::Relaxed) {
            break;
        }
        tasks.spawn(job(Arc::clone(shared), item));
    }
    while let Some(joined) = tasks.join_next().await {
        finished.record(joined);
    }
    finished
}
