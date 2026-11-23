use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use reqwest::Method;
use reqwest::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use tokio::sync::oneshot;

use crate::files::Found;
use crate::payload::Prepare;
use crate::request::{Op, Shared, object_url, send};
use crate::stats::{self, UploadTotals};
use crate::tasks::run_all;

/// Uploads `files` while reporting throughput; the inner result fails if any upload failed.
pub(crate) async fn upload_all(
    shared: &Arc<Shared>,
    files: Vec<Found>,
    csv: Option<BufWriter<File>>,
) -> Result<(UploadTotals, Result<()>)> {
    let (stop, stopped) = oneshot::channel();
    let reporter = tokio::spawn(stats::report(
        Arc::clone(&shared.stats),
        Arc::clone(&shared.limiter),
        shared.config.stats_interval,
        csv,
        stopped,
    ));

    let finished = run_all(shared, files, |shared, file| async move {
        let result = upload(&shared, &file.path, &file.key).await;
        if result.is_err() {
            shared.stats.failed();
        }
        result.with_context(|| file.key)
    })
    .await;

    let _ = stop.send(());
    let upload = reporter.await?;
    let total = shared.stats.total_files;
    let finished = finished
        .into_result(|failed| format!("{failed} of {total} uploads failed"))
        .map(drop);
    Ok((upload, finished))
}

async fn upload(shared: &Shared, path: &Path, key: &str) -> Result<()> {
    let config = &shared.config;
    let payload = {
        let _cpu = shared.cpu.acquire().await?;
        let prepare = Prepare {
            path: path.to_owned(),
            compression: config.compression,
            crc32c: config.crc32c,
        };
        tokio::task::spawn_blocking(move || prepare.run()).await??
    };
    let url = object_url(
        &shared.remote.base_url,
        &config.bucket,
        config.prefix(),
        key,
    )?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    send(shared, Op::Put, || {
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
        if let Some(crc32c) = &payload.crc32c {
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
