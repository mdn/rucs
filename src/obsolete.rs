use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use tokio::task::JoinSet;

use crate::MAX_REPORTED_FAILURES;
use crate::config::Obsolete;
use crate::request::{Op, Shared, object_url, send};
use crate::stats::PhaseTimes;

const LIST_PAGE_SIZE: usize = 1000;

#[doc(hidden)]
/// What `Obsolete` found and did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Deletion {
    pub found: u64,
    pub deleted: u64,
    /// Replaced after listing, so left alone.
    pub changed: u64,
    pub dry_run: bool,
}

#[derive(Deserialize)]
struct Listing {
    #[serde(default)]
    items: Vec<Listed>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct Listed {
    name: String,
    generation: String,
}

/// Whether `key` is `keep` itself or lies below it, at a path segment boundary.
fn is_kept(key: &str, keep: &[&str]) -> bool {
    keep.iter().any(|kept| {
        key.strip_prefix(kept)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

async fn list_objects(shared: &Shared, prefix: &str) -> Result<Vec<Listed>> {
    let config = &shared.config;
    let mut objects = Vec::new();
    let mut page_token: Option<String> = None;
    loop {
        let mut url = shared.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &config.bucket, "o"]);
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("prefix", prefix)
                .append_pair("fields", "items(name,generation),nextPageToken")
                .append_pair("maxResults", &LIST_PAGE_SIZE.to_string());
            if let Some(token) = &page_token {
                query.append_pair("pageToken", token);
            }
        }
        let request = || shared.request(Method::GET, url.clone());
        let listed = send(shared, Op::List, prefix, request)
            .await
            .context("cannot list objects")?;
        let page: Listing = serde_json::from_slice(&listed.body).context("cannot parse listing")?;
        objects.extend(page.items);
        page_token = page.next_page_token;
        if page_token.is_none() {
            return Ok(objects);
        }
    }
}

enum Deleted {
    /// Deleted now, or already gone.
    Gone,
    /// Replaced after listing, so left alone.
    Changed,
}

async fn delete_object(shared: &Shared, name: &str, generation: &str) -> Result<Deleted> {
    let config = &shared.config;
    let url = object_url(&shared.base_url, &config.bucket, "", name)?;
    let accepted = send(shared, Op::Delete, name, || {
        shared
            .request(Method::DELETE, url.clone())
            // A replacement after listing must survive.
            .header("x-goog-if-generation-match", generation)
    })
    .await?;
    Ok(match accepted.status {
        StatusCode::PRECONDITION_FAILED => Deleted::Changed,
        _ => Deleted::Gone,
    })
}

/// Deletes the objects under the destination that `expected` (the uploaded keys) and `options.keep` do not cover.
pub(crate) async fn delete_obsolete(
    shared: &Arc<Shared>,
    options: &Obsolete,
    expected: &HashSet<String>,
    times: &mut PhaseTimes,
) -> Result<Deletion> {
    let prefix = format!("{}/", shared.config.prefix);
    let keep: Vec<&str> = options
        .keep
        .iter()
        .map(|kept| kept.trim_matches('/'))
        .filter(|kept| !kept.is_empty())
        .collect();

    let listing = Instant::now();
    let listed = list_objects(shared, &prefix).await?;
    times.list = listing.elapsed();
    let mut obsolete: Vec<Listed> = listed
        .into_iter()
        .filter(|object| {
            // Folder placeholders hold no content.
            !object.name.ends_with('/')
                && object.name.strip_prefix(&prefix).is_some_and(|key| {
                    !key.is_empty() && !expected.contains(key) && !is_kept(key, &keep)
                })
        })
        .collect();
    obsolete.sort_by(|a, b| a.name.cmp(&b.name));

    let mut deletion = Deletion {
        found: obsolete.len() as u64,
        dry_run: options.dry_run,
        ..Deletion::default()
    };
    let verb = if options.dry_run {
        "would delete"
    } else {
        "deleting"
    };
    eprintln!("{verb} {} obsolete objects under {prefix}", obsolete.len());
    for object in obsolete.iter().take(MAX_REPORTED_FAILURES) {
        eprintln!("  {}", object.name);
    }
    if obsolete.len() > MAX_REPORTED_FAILURES {
        eprintln!("  ... and {} more", obsolete.len() - MAX_REPORTED_FAILURES);
    }
    if options.dry_run {
        return Ok(deletion);
    }

    let deleting = Instant::now();
    let mut failures = Vec::new();
    let mut tasks = JoinSet::new();
    for object in obsolete {
        while tasks.len() >= shared.limiter.limit() * 2 {
            reap(&mut tasks, &mut deletion, &mut failures).await;
        }
        if shared.abort.load(Ordering::Relaxed) {
            break;
        }
        let shared = Arc::clone(shared);
        tasks.spawn(async move {
            delete_object(&shared, &object.name, &object.generation)
                .await
                .with_context(|| object.name)
        });
    }
    while !tasks.is_empty() {
        reap(&mut tasks, &mut deletion, &mut failures).await;
    }
    times.delete = deleting.elapsed();

    if !failures.is_empty() {
        let shown = failures
            .iter()
            .take(MAX_REPORTED_FAILURES)
            .map(|error| format!("  {error:#}"))
            .collect::<Vec<_>>()
            .join("\n");
        bail!(
            "{} of {} deletions failed:\n{shown}",
            failures.len(),
            deletion.found
        );
    }
    Ok(deletion)
}

async fn reap(
    tasks: &mut JoinSet<Result<Deleted>>,
    deletion: &mut Deletion,
    failures: &mut Vec<anyhow::Error>,
) {
    match tasks.join_next().await {
        Some(Ok(Ok(Deleted::Gone))) => deletion.deleted += 1,
        Some(Ok(Ok(Deleted::Changed))) => deletion.changed += 1,
        Some(Ok(Err(error))) => failures.push(error),
        Some(Err(error)) => failures.push(anyhow!(error)),
        None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_matches_whole_path_segments() {
        let cases = [
            ("static/a.js", true),
            ("static", true),
            ("static-old/a.js", false),
            ("en-us/static/a.js", false),
            ("other/a.js", false),
        ];
        for (key, expected) in cases {
            assert_eq!(is_kept(key, &["static"]), expected, "{key}");
        }
        assert!(!is_kept("static/a.js", &[]), "no kept prefixes");
    }
}
