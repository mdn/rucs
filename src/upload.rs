use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use reqwest::Method;
use reqwest::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};

use crate::files::Found;
use crate::payload::Prepare;
use crate::request::{Shared, object_url, send};
use crate::tasks::run_all;

/// Uploads `files`, and fails if any upload failed.
pub(crate) async fn upload_all(shared: &Arc<Shared>, files: Vec<Found>) -> Result<()> {
    let total = files.len();
    let finished = run_all(shared, files, |shared, file| async move {
        upload(&shared, &file.path, &file.key)
            .await
            .with_context(|| file.key)
    })
    .await;
    finished.into_result(|failed| format!("{failed} of {total} uploads failed"))?;
    Ok(())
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
    let url = object_url(&shared.remote.base_url, &config.bucket, &config.prefix, key)?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    send(shared, || {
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
    .await
}
