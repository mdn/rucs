use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use reqwest::Method;
use reqwest::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::files::Found;
use crate::payload::{Payload, Prepare};
use crate::request::{Operation, Shared, object_url, send};
use crate::stats::{self, StatsLog, UploadTotals};
use crate::tasks::run_all;
use crate::unmatched::{Destination, Listed};

/// Uploads `files` to every target while reporting throughput; the inner result fails if any upload failed.
///
/// Files that match an object in the listing of a target (`existing`, by target) are skipped there.
pub(crate) async fn upload_all(
    shared: &Arc<Shared>,
    files: Vec<Found>,
    stats_log: StatsLog,
    existing: Vec<Option<Arc<Destination>>>,
) -> Result<(UploadTotals, StatsLog, Result<()>)> {
    let (stop, stopped) = oneshot::channel();
    let reporter = tokio::spawn(stats::report(
        Arc::clone(&shared.stats),
        shared.limiters.clone(),
        shared.config.stats_interval,
        stats_log,
        stopped,
    ));

    let existing = Arc::new(existing);
    let finished = run_all(shared, None, files, |shared, file| {
        let existing = Arc::clone(&existing);
        async move { upload(shared, file, existing).await }
    })
    .await;

    let _ = stop.send(());
    let (upload, stats_log) = reporter.await?;
    let total = shared.stats.total_files;
    let failed = upload.failed;
    let finished = finished
        .into_result(|_| format!("{failed} of {total} uploads failed"))
        .map(drop);
    Ok((upload, stats_log, finished))
}

/// Whether `listed` is the object that uploading `payload` would write.
fn is_unchanged(
    listed: &Listed,
    payload: &Payload,
    content_type: &str,
    cache_control: Option<&str>,
) -> bool {
    listed.size.as_deref() == Some(payload.body.len().to_string().as_str())
        && listed.crc32c.is_some()
        && listed.crc32c == payload.crc32c
        && listed.content_encoding.as_deref() == payload.encoding
        && listed.content_type.as_deref() == Some(content_type)
        && listed.cache_control.as_deref() == cache_control
}

/// Reads and encodes `file` once, and writes it to every target concurrently.
async fn upload(
    shared: Arc<Shared>,
    file: Found,
    existing: Arc<Vec<Option<Arc<Destination>>>>,
) -> Result<()> {
    let targets = shared.config.targets.len();
    let payload = match prepare(&shared, &file.path, existing.iter().any(Option::is_some)).await {
        Ok(payload) => Arc::new(payload),
        Err(error) => {
            for _ in 0..targets {
                shared.stats.failed();
            }
            return Err(error.context(file.key));
        }
    };
    let key: Arc<str> = Arc::from(file.key);
    let mut puts = JoinSet::new();
    for target in 0..targets {
        let (shared, payload, key) = (Arc::clone(&shared), Arc::clone(&payload), Arc::clone(&key));
        let existing = existing[target].clone();
        puts.spawn(async move {
            let result = upload_to(&shared, target, &key, &payload, existing.as_deref()).await;
            if result.is_err() {
                shared.stats.failed();
            }
            result.with_context(|| shared.describe_key(target, &key))
        });
    }
    let mut failures = Vec::new();
    while let Some(joined) = puts.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failures.push(format!("{error:#}")),
            Err(error) => failures.push(error.to_string()),
        }
    }
    match failures.is_empty() {
        true => Ok(()),
        false => Err(anyhow!(failures.join("\n  "))),
    }
}

async fn prepare(shared: &Shared, path: &Path, compare: bool) -> Result<Payload> {
    let _cpu = shared.cpu.acquire().await?;
    let prepare = Prepare {
        path: path.to_owned(),
        compression: shared.config.compression,
        crc32c: shared.config.crc32c || compare,
    };
    tokio::task::spawn_blocking(move || prepare.run()).await?
}

async fn upload_to(
    shared: &Shared,
    target: usize,
    key: &str,
    payload: &Payload,
    existing: Option<&Destination>,
) -> Result<()> {
    let config = &shared.config;
    let destination = shared.target(target);
    let url = object_url(
        &shared.remote.base_url,
        &destination.bucket,
        &destination.prefix,
        key,
    )?;
    let content_type = mime_guess::from_path(key).first_or_octet_stream();

    let cache_control = config.cache_control.as_deref();
    let listed = existing.and_then(|existing| existing.find(key));
    if listed
        .is_some_and(|listed| is_unchanged(listed, payload, content_type.as_ref(), cache_control))
    {
        shared.stats.unchanged();
        return Ok(());
    }
    if config.dry_run {
        shared
            .stats
            .uploaded(payload.raw_len, payload.body.len() as u64);
        return Ok(());
    }

    send(shared, target, Operation::Put, || {
        let mut request = shared
            .remote
            .request(Method::PUT, url.clone())
            .header(CONTENT_TYPE, content_type.as_ref())
            // hyper omits it for empty bodies, which Cloud Storage rejects with 411.
            .header(CONTENT_LENGTH, payload.body.len())
            .body(payload.body.clone());
        if let Some(encoding) = payload.encoding {
            request = request.header(CONTENT_ENCODING, encoding);
        }
        if let Some(crc32c) = payload.crc32c.as_ref().filter(|_| config.crc32c) {
            request = request.header("x-goog-hash", format!("crc32c={crc32c}"));
        }
        if let Some(cache_control) = &shared.remote.cache_control {
            request = request.header(CACHE_CONTROL, cache_control);
        }
        request
    })
    .await?;
    shared
        .stats
        .uploaded(payload.raw_len, payload.body.len() as u64);
    Ok(())
}
