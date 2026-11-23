use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use reqwest::Method;
use reqwest::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};

use crate::files::Found;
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
    let body = {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))
        })
        .await??
    };
    let url = object_url(&shared.remote.base_url, &config.bucket, &config.prefix, key)?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    let mut request = shared
        .remote
        .request(Method::PUT, url)
        .header(CONTENT_TYPE, content_type.as_ref())
        // hyper omits it for empty bodies, which Cloud Storage rejects with 411.
        .header(CONTENT_LENGTH, body.len())
        .body(body);
    if let Some(cache_control) = &shared.remote.cache_control {
        request = request.header(CACHE_CONTROL, cache_control);
    }
    send(shared, request).await
}
