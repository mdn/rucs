use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use reqwest::Method;
use reqwest::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use tokio::sync::oneshot;

use crate::files::Found;
use crate::payload::{Payload, Prepare};
use crate::request::{Operation, Shared, object_url, send};
use crate::stats::{self, StatsLog, UploadTotals};
use crate::tasks::run_all;
use crate::unmatched::{Destination, Listed};

/// Uploads `files` while reporting throughput; the inner result fails if any upload failed.
///
/// Files that match an object in `existing` are skipped.
pub(crate) async fn upload_all(
    shared: &Arc<Shared>,
    files: Vec<Found>,
    stats_log: StatsLog,
    existing: Option<Arc<Destination>>,
) -> Result<(UploadTotals, StatsLog, Result<()>)> {
    let (stop, stopped) = oneshot::channel();
    let reporter = tokio::spawn(stats::report(
        Arc::clone(&shared.stats),
        Arc::clone(&shared.limiter),
        shared.config.stats_interval,
        stats_log,
        stopped,
    ));

    let finished = run_all(shared, files, |shared, file| {
        let existing = existing.clone();
        async move {
            let result = upload(&shared, &file.path, &file.key, existing.as_deref()).await;
            if result.is_err() {
                shared.stats.failed();
            }
            result.with_context(|| file.key)
        }
    })
    .await;

    let _ = stop.send(());
    let (upload, stats_log) = reporter.await?;
    let total = shared.stats.total_files;
    let finished = finished
        .into_result(|failed| format!("{failed} of {total} uploads failed"))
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

async fn upload(
    shared: &Shared,
    path: &Path,
    key: &str,
    existing: Option<&Destination>,
) -> Result<()> {
    let config = &shared.config;
    let payload = {
        let _cpu = shared.cpu.acquire().await?;
        let prepare = Prepare {
            path: path.to_owned(),
            compression: config.compression,
            crc32c: config.crc32c || existing.is_some(),
        };
        tokio::task::spawn_blocking(move || prepare.run()).await??
    };
    let url = object_url(&shared.remote.base_url, &config.bucket, &config.prefix, key)?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    let cache_control = config.cache_control.as_deref();
    let listed = existing.and_then(|existing| existing.find(key));
    if listed
        .is_some_and(|listed| is_unchanged(listed, &payload, content_type.as_ref(), cache_control))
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

    send(shared, Operation::Put, || {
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
