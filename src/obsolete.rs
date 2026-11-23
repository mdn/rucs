use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use reqwest::{Method, StatusCode};
use serde::Deserialize;

use crate::config::{Obsolete, Prefix};
use crate::request::{Op, Shared, object_url, send};
use crate::stats::PhaseTimes;
use crate::tasks::run_all;

const LIST_PAGE_SIZE: usize = 1000;
const MAX_LISTED_OBSOLETE: usize = 20;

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
pub(crate) struct Listed {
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
        let mut url = shared.remote.base_url.clone();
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
        let request = || shared.remote.request(Method::GET, url.clone());
        let listed = send(shared, Op::List, request)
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
    let url = object_url(&shared.remote.base_url, &config.bucket, "", name)?;
    let accepted = send(shared, Op::Delete, || {
        shared
            .remote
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

/// Lists the objects under `prefix` that `expected` (the uploaded keys) and `options.keep` do not cover.
pub(crate) async fn list_obsolete(
    shared: &Shared,
    prefix: &Prefix,
    options: &Obsolete,
    expected: &HashSet<String>,
) -> Result<Vec<Listed>> {
    let prefix = format!("{}/", prefix.as_str());
    let keep: Vec<&str> = options
        .keep
        .iter()
        .map(|kept| kept.trim_matches('/'))
        .filter(|kept| !kept.is_empty())
        .collect();

    let mut obsolete: Vec<Listed> = list_objects(shared, &prefix)
        .await?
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
    Ok(obsolete)
}

/// Deletes the `obsolete` objects, unless `options.dry_run`.
pub(crate) async fn delete_listed(
    shared: &Arc<Shared>,
    prefix: &Prefix,
    options: &Obsolete,
    obsolete: Vec<Listed>,
    times: &mut PhaseTimes,
) -> Result<Deletion> {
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
    eprintln!(
        "{verb} {} obsolete objects under {}/",
        obsolete.len(),
        prefix.as_str()
    );
    for object in obsolete.iter().take(MAX_LISTED_OBSOLETE) {
        eprintln!("  {}", object.name);
    }
    if obsolete.len() > MAX_LISTED_OBSOLETE {
        eprintln!("  ... and {} more", obsolete.len() - MAX_LISTED_OBSOLETE);
    }
    if options.dry_run {
        return Ok(deletion);
    }

    let deleting = Instant::now();
    let finished = run_all(shared, obsolete, |shared, object| async move {
        delete_object(&shared, &object.name, &object.generation)
            .await
            .with_context(|| object.name)
    })
    .await;
    times.delete = deleting.elapsed();

    let found = deletion.found;
    let deleted = finished.into_result(|failed| format!("{failed} of {found} deletions failed"))?;
    deletion.changed = deleted
        .iter()
        .filter(|deleted| matches!(deleted, Deleted::Changed))
        .count() as u64;
    deletion.deleted = deleted.len() as u64 - deletion.changed;
    Ok(deletion)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_matches_whole_path_segments() {
        struct Case {
            key: &'static str,
            keep: &'static [&'static str],
            expected: bool,
        }
        let cases = [
            Case {
                key: "static/a.js",
                keep: &["static"],
                expected: true,
            },
            Case {
                key: "static",
                keep: &["static"],
                expected: true,
            },
            Case {
                key: "static-old/a.js",
                keep: &["static"],
                expected: false,
            },
            Case {
                key: "en-us/static/a.js",
                keep: &["static"],
                expected: false,
            },
            Case {
                key: "other/a.js",
                keep: &["static"],
                expected: false,
            },
            Case {
                key: "static/a.js",
                keep: &[],
                expected: false,
            },
        ];
        for case in cases {
            let actual = is_kept(case.key, case.keep);
            assert_eq!(actual, case.expected, "{} in {:?}", case.key, case.keep);
        }
    }
}
