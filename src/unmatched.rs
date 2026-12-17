use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;

use crate::config::{DeleteUnmatched, Prefix};
use crate::request::{Operation, Shared, object_url, send};
use crate::tasks::run_all;

const LIST_PAGE_SIZE: usize = 1000;
/// Below the page size, so that a range with some unmatched objects still fits one page.
const LIST_RANGE_KEYS: usize = 800;
const MAX_LISTED_UNMATCHED: usize = 20;

/// What `DeleteUnmatched` found and did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Deletion {
    /// Objects that were not uploaded and are not kept.
    pub found: u64,
    /// Found objects that are gone now, including those that were already gone.
    pub deleted: u64,
    /// Replaced after listing, so left alone.
    pub changed: u64,
}

impl std::ops::AddAssign for Deletion {
    fn add_assign(&mut self, other: Self) {
        self.found += other.found;
        self.deleted += other.deleted;
        self.changed += other.changed;
    }
}

#[derive(Deserialize)]
struct Listing {
    #[serde(default)]
    items: Vec<Listed>,
    /// Only listed with a delimiter.
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

/// What `list_objects` lists.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pages {
    All,
    /// The first non-empty page, to split the rest of the range.
    First,
    /// Every page with `delimiter=/`: the objects directly below the prefix, and the prefixes one level below.
    Level,
}

/// What `list_objects` listed.
#[derive(Default)]
pub(crate) struct Page {
    pub(crate) objects: Vec<Listed>,
    /// With `Pages::Level`, ending with `/`.
    pub(crate) prefixes: Vec<String>,
    /// With `Pages::First`, whether more follow.
    pub(crate) more: bool,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listed {
    pub(crate) name: String,
    generation: String,
    // Only listed with `Config::skip_unchanged`.
    /// Decimal string, as the JSON API returns it.
    pub(crate) size: Option<String>,
    pub(crate) crc32c: Option<String>,
    pub(crate) content_encoding: Option<String>,
    pub(crate) content_type: Option<String>,
    pub(crate) cache_control: Option<String>,
}

/// An object to delete, with the URL its name was checked against.
pub(crate) struct Unmatched {
    pub(crate) name: String,
    generation: String,
    url: Url,
}

impl Unmatched {
    /// `None`, with a warning, if `object_url` would address another object.
    pub(crate) fn of(shared: &Shared, target: usize, object: &Listed) -> Option<Self> {
        let bucket = &shared.target(target).bucket;
        match object_url(&shared.remote.base_url, bucket, "", &object.name) {
            Ok(url) => Some(Unmatched {
                name: object.name.clone(),
                generation: object.generation.clone(),
                url,
            }),
            Err(error) => {
                eprintln!(
                    "warning: not deleting {}: {error}",
                    shared.describe_object(target, &object.name)
                );
                None
            }
        }
    }
}

/// Whether `key` is `keep` itself or lies below it, at a path segment boundary.
fn is_kept(key: &str, keep: &[Prefix]) -> bool {
    keep.iter().any(|kept| {
        key.strip_prefix(kept.as_str())
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

/// Object names from `start` (inclusive) to `end` (exclusive), unbounded where `None`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Range {
    pub(crate) start: Option<String>,
    pub(crate) end: Option<String>,
}

/// Splits the names under `prefix` at every `size`th expected key, to list the ranges concurrently.
///
/// The destination mostly holds what an earlier run uploaded, so the expected keys spread it evenly.
fn ranges(prefix: &str, expected: &HashSet<String>, size: usize) -> Vec<Range> {
    let mut keys: Vec<&str> = expected.iter().map(String::as_str).collect();
    keys.sort_unstable();
    let bounds: Vec<String> = keys
        .into_iter()
        .skip(size)
        .step_by(size)
        .map(|key| format!("{prefix}{key}"))
        .collect();
    let starts = std::iter::once(None).chain(bounds.iter().cloned().map(Some));
    let ends = bounds.iter().cloned().map(Some).chain([None]);
    starts
        .zip(ends)
        .map(|(start, end)| Range { start, end })
        .collect()
}

/// Lists the objects under `prefix` in `range`.
pub(crate) async fn list_objects(
    shared: &Shared,
    target: usize,
    prefix: &str,
    range: &Range,
    pages: Pages,
) -> Result<Page> {
    let config = &shared.config;
    let bucket = &shared.target(target).bucket;
    let mut listed = Page::default();
    let mut page_token: Option<String> = None;
    loop {
        let mut url = shared.remote.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", bucket, "o"]);
        {
            let mut query = url.query_pairs_mut();
            let fields = if config.skip_unchanged {
                "items(name,generation,size,crc32c,contentEncoding,contentType,cacheControl),nextPageToken"
            } else {
                "items(name,generation),prefixes,nextPageToken"
            };
            query
                .append_pair("prefix", prefix)
                .append_pair("fields", fields)
                .append_pair("maxResults", &LIST_PAGE_SIZE.to_string());
            if let Some(start) = &range.start {
                query.append_pair("startOffset", start);
            }
            if let Some(end) = &range.end {
                query.append_pair("endOffset", end);
            }
            if pages == Pages::Level {
                query.append_pair("delimiter", "/");
            }
            if let Some(token) = &page_token {
                query.append_pair("pageToken", token);
            }
        }
        let request = || shared.remote.request(Method::GET, url.clone());
        shared.stats.listings.fetch_add(1, Ordering::Relaxed);
        let accepted = send(shared, target, Operation::List, request)
            .await
            .context("cannot list objects")?;
        let page: Listing =
            serde_json::from_slice(&accepted.body).context("cannot parse listing")?;
        listed.objects.extend(page.items);
        listed.prefixes.extend(page.prefixes);
        page_token = page.next_page_token;
        // A page may be empty although more follow.
        if page_token.is_none() || (pages == Pages::First && !listed.objects.is_empty()) {
            listed.more = page_token.is_some();
            return Ok(listed);
        }
    }
}

enum Deleted {
    /// Deleted now, or already gone.
    Gone,
    /// Replaced after listing, so left alone.
    Changed,
}

async fn delete_object(shared: &Shared, target: usize, object: &Unmatched) -> Result<Deleted> {
    let accepted = send(shared, target, Operation::Delete, || {
        shared
            .remote
            .request(Method::DELETE, object.url.clone())
            // A replacement after listing must survive.
            .header("x-goog-if-generation-match", &object.generation)
    })
    .await?;
    Ok(match accepted.status {
        StatusCode::PRECONDITION_FAILED => Deleted::Changed,
        _ => Deleted::Gone,
    })
}

/// Every object under the destination, sorted and deduplicated by name.
pub(crate) struct Destination {
    /// Object name prefix of the destination, empty for a whole bucket.
    prefix: String,
    objects: Vec<Listed>,
}

impl Destination {
    /// The object that uploading `key` would replace.
    pub(crate) fn find(&self, key: &str) -> Option<&Listed> {
        let name = format!("{}{key}", self.prefix);
        let index = self
            .objects
            .binary_search_by(|listed| listed.name.as_str().cmp(&name))
            .ok()?;
        Some(&self.objects[index])
    }

    /// The objects that `expected` (the uploaded keys) and `options.keep` do not cover.
    pub(crate) fn unmatched(
        &self,
        shared: &Shared,
        target: usize,
        options: &DeleteUnmatched,
        expected: &HashSet<String>,
    ) -> Vec<Unmatched> {
        self.objects
            .iter()
            .filter(|object| {
                // Folder placeholders hold no content.
                !object.name.ends_with('/')
                    && object.name.strip_prefix(&self.prefix).is_some_and(|key| {
                        !key.is_empty() && !expected.contains(key) && !is_kept(key, &options.keep)
                    })
            })
            .filter_map(|object| Unmatched::of(shared, target, object))
            .collect()
    }
}

/// Lists every object under `target`.
///
/// `expected` (the keys to upload) only decides where to split the listing into ranges.
pub(crate) async fn list_destination(
    shared: &Arc<Shared>,
    target: usize,
    expected: &HashSet<String>,
) -> Result<Destination> {
    let prefix = match shared.target(target).prefix.as_str() {
        "" => String::new(),
        prefix => format!("{prefix}/"),
    };

    let ranges = ranges(&prefix, expected, LIST_RANGE_KEYS);
    let total = ranges.len();
    let listed = {
        let prefix: Arc<str> = Arc::from(prefix.as_str());
        run_all(shared, Some(target), ranges, move |shared, range| {
            let prefix = Arc::clone(&prefix);
            async move {
                let listed = list_objects(&shared, target, &prefix, &range, Pages::All).await?;
                Ok(listed.objects)
            }
        })
        .await
        .into_result(|failed| format!("listing failed for {failed} of {total} ranges"))?
    };
    // An aborted run leaves ranges unlisted without failing any.
    if listed.len() != total {
        bail!("listing aborted");
    }

    let mut objects: Vec<Listed> = listed.into_iter().flatten().collect();
    objects.sort_by(|a, b| a.name.cmp(&b.name));
    // A server that ignores the offsets returns every object once per range.
    objects.dedup_by(|a, b| a.name == b.name);
    Ok(Destination { prefix, objects })
}

fn announce(shared: &Shared, target: usize, verb: &str, unmatched: &[Unmatched]) {
    // Object names alone do not tell the buckets apart.
    let location = match shared.target(target).prefix.as_str() {
        "" => shared
            .label(target)
            .map_or("in the bucket".to_owned(), |label| format!("in {label}")),
        prefix => format!("under {}/", shared.describe_object(target, prefix)),
    };
    eprintln!("{verb} {} unmatched objects {location}", unmatched.len());
}

/// Reports the `unmatched` objects of `target` that a dry run would delete, in full and on standard output.
pub(crate) fn report_unmatched(
    shared: &Shared,
    target: usize,
    unmatched: &[Unmatched],
) -> Deletion {
    announce(shared, target, "would delete", unmatched);
    // On standard output, so that it can be inspected or piped.
    for object in unmatched {
        println!("{}", shared.describe_object(target, &object.name));
    }
    Deletion {
        found: unmatched.len() as u64,
        ..Deletion::default()
    }
}

/// Deletes the `unmatched` objects of `target`.
pub(crate) async fn delete_unmatched(
    shared: &Arc<Shared>,
    target: usize,
    unmatched: Vec<Unmatched>,
) -> Result<Deletion> {
    announce(shared, target, "deleting", &unmatched);
    for object in unmatched.iter().take(MAX_LISTED_UNMATCHED) {
        eprintln!("  {}", shared.describe_object(target, &object.name));
    }
    if unmatched.len() > MAX_LISTED_UNMATCHED {
        eprintln!("  ... and {} more", unmatched.len() - MAX_LISTED_UNMATCHED);
    }
    let (deletion, finished) = delete_objects(shared, target, unmatched).await;
    finished.map(|()| deletion)
}

/// Deletes `objects` of `target` concurrently, each only in its listed generation.
///
/// Counts what was deleted even if some deletions failed.
pub(crate) async fn delete_objects(
    shared: &Arc<Shared>,
    target: usize,
    objects: Vec<Unmatched>,
) -> (Deletion, Result<()>) {
    let found = objects.len() as u64;
    let finished = run_all(shared, Some(target), objects, |shared, object| async move {
        let deleted = delete_object(&shared, target, &object).await;
        shared.stats.deleted(deleted.is_ok());
        let described = shared.describe_object(target, &object.name);
        if let Ok(Deleted::Changed) = deleted {
            // Cloud Storage also answers 412 under load, so name what is left behind.
            eprintln!("warning: not deleted {described}: replaced since listing");
        }
        deleted.with_context(|| described)
    })
    .await;

    let (deleted, finished) =
        finished.partition(|failed| format!("{failed} of {found} deletions failed"));
    let changed = deleted
        .iter()
        .filter(|deleted| matches!(deleted, Deleted::Changed))
        .count() as u64;
    let deletion = Deletion {
        found,
        deleted: deleted.len() as u64 - changed,
        changed,
    };
    (deletion, finished)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_split_at_every_nth_expected_key() {
        struct Case {
            name: &'static str,
            keys: &'static [&'static str],
            size: usize,
            /// The bounds between consecutive ranges.
            bounds: &'static [&'static str],
        }
        let cases = [
            Case {
                name: "fewer keys than a range",
                keys: &["b", "a"],
                size: 2,
                bounds: &[],
            },
            Case {
                name: "sorted before splitting",
                keys: &["c", "a", "e", "b", "d"],
                size: 2,
                bounds: &["p/c", "p/e"],
            },
            Case {
                name: "no empty range at the end",
                keys: &["a", "b", "c", "d"],
                size: 2,
                bounds: &["p/c"],
            },
        ];
        for case in cases {
            let expected = case.keys.iter().map(|key| (*key).to_owned()).collect();
            let ranges = ranges("p/", &expected, case.size);

            let bounds = case.bounds.iter().map(|bound| Some((*bound).to_owned()));
            let starts: Vec<_> = [None].into_iter().chain(bounds.clone()).collect();
            let ends: Vec<_> = bounds.chain([None]).collect();
            let actual_starts: Vec<_> = ranges.iter().map(|range| range.start.clone()).collect();
            let actual_ends: Vec<_> = ranges.iter().map(|range| range.end.clone()).collect();
            assert_eq!(actual_starts, starts, "{}", case.name);
            assert_eq!(actual_ends, ends, "{}", case.name);
        }
    }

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
            Case {
                key: "docs/a.html",
                keep: &["static", "docs"],
                expected: true,
            },
            Case {
                key: "static/a.js",
                keep: &["static", "docs"],
                expected: true,
            },
            Case {
                key: "docs-old/a.html",
                keep: &["static", "docs"],
                expected: false,
            },
        ];
        for case in cases {
            let keep: Vec<Prefix> = case
                .keep
                .iter()
                .map(|kept| Prefix::new(*kept).unwrap())
                .collect();
            let actual = is_kept(case.key, &keep);
            assert_eq!(actual, case.expected, "{} in {:?}", case.key, case.keep);
        }
    }
}
