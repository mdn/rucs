//! `rucs rm`: deletes every object below each target prefix, then its folders.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;

use crate::CUT_INTERVAL;
use crate::config::Config;
use crate::limiter::Limiter;
use crate::request::{Operation, Remote, Shared, send};
use crate::stats::{Concurrency, Stats, write_retries};
use crate::tasks::{Finished, run_all};
use crate::unmatched::{Deletion, Listed, Pages, Range, Unmatched, delete_objects, list_objects};

const FOLDER_PAGE_SIZE: usize = 1000;
/// What `remove` found and did, added up over every target.
#[derive(Debug, Default)]
pub struct Removal {
    pub objects: Deletion,
    /// `changed` counts the folders left alone because they were not empty.
    pub folders: Deletion,
    pub failed: u64,
    /// Listing every target, before deleting.
    pub list: Duration,
    /// Listing requests, for objects and folders.
    pub listings: u64,
    /// Deleting the objects and folders of every target.
    pub delete: Duration,
    pub peak_per_s: f64,
    pub retries: u64,
    pub retry_causes: BTreeMap<String, u64>,
    pub limit_decreases: u64,
    pub final_limit: usize,
    /// Nothing was deleted; `found` counts what would be.
    pub dry_run: bool,
    pub targets: usize,
}

impl Removal {
    fn per_s(&self) -> f64 {
        let deleted = self.objects.deleted + self.folders.deleted;
        deleted as f64 / self.delete.as_secs_f64().max(f64::EPSILON)
    }
}

impl std::fmt::Display for Removal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let under = match self.targets {
            0 | 1 => String::new(),
            targets => format!(" under {targets} prefixes"),
        };
        let (objects, folders) = (&self.objects, &self.folders);
        if self.dry_run {
            return write!(
                f,
                "Would delete {} objects and {} folders{under} (dry run)\n  list:    {:.1}s listing, {} requests",
                objects.found,
                folders.found,
                self.list.as_secs_f64(),
                self.listings
            );
        }
        writeln!(
            f,
            "Deleted {} objects and {} folders{under} ({} failed) in {:.1}s",
            objects.deleted,
            folders.deleted,
            self.failed,
            self.delete.as_secs_f64()
        )?;
        writeln!(f, "  average: {:.0} deletions/s", self.per_s())?;
        writeln!(
            f,
            "  peak:    {:.0} deletions/s",
            self.peak_per_s.max(self.per_s())
        )?;
        writeln!(
            f,
            "  list:    {:.1}s listing {} objects and {} folders in {} requests, not included above",
            self.list.as_secs_f64(),
            objects.found,
            folders.found,
            self.listings
        )?;
        if objects.changed > 0 {
            writeln!(
                f,
                "  replaced: {} objects since listing, not deleted",
                objects.changed
            )?;
        }
        if folders.changed > 0 {
            writeln!(f, "  not empty: {} folders, not deleted", folders.changed)?;
        }
        write_retries(
            f,
            self.retries,
            self.limit_decreases,
            self.final_limit,
            &self.retry_causes,
        )
    }
}

/// Everything below the prefix of one target.
struct Found {
    objects: Vec<Unmatched>,
    /// Folder names end with `/`; empty without hierarchical namespace.
    folders: Vec<String>,
}

/// Deletes every object below the prefix of each target, then the folders that held them.
///
/// Nothing is deleted unless every target was listed.
#[doc(hidden)]
pub async fn remove(config: Config) -> Result<Removal> {
    let remote = Remote::new(&config)?;
    let targets = config.targets.len();
    let shared = Arc::new(Shared {
        limiters: (0..targets)
            .map(|_| Limiter::new(config.concurrency, CUT_INTERVAL))
            .collect(),
        stats: Arc::new(Stats::default()),
        config,
        remote,
        cpu: Semaphore::new(1),
        abort: AtomicBool::new(false),
    });

    let listing = Instant::now();
    let handles: Vec<_> = (0..targets)
        .map(|target| {
            let shared = Arc::clone(&shared);
            tokio::spawn(async move { list_target(&shared, target).await })
        })
        .collect();
    let mut found = Vec::with_capacity(targets);
    let mut failures = Vec::new();
    for (target, handle) in handles.into_iter().enumerate() {
        match handle.await.map_err(|error| anyhow!(error)).flatten() {
            Ok(listed) => found.push(listed),
            Err(error) => failures.push(format!("{}: {error:#}", shared.target(target))),
        }
    }
    let list = listing.elapsed();
    if !failures.is_empty() {
        bail!("{}\nnothing was deleted", failures.join("\n"));
    }

    let dry_run = shared.config.dry_run;
    let verb = if dry_run { "would delete" } else { "deleting" };
    let mut removal = Removal {
        list,
        listings: shared.stats.listings.load(Ordering::Relaxed),
        dry_run,
        targets,
        ..Removal::default()
    };
    for (target, listed) in found.iter().enumerate() {
        eprintln!(
            "{verb} {} objects and {} folders under {}/",
            listed.objects.len(),
            listed.folders.len(),
            shared.target(target)
        );
        removal.objects.found += listed.objects.len() as u64;
        removal.folders.found += listed.folders.len() as u64;
    }
    if dry_run {
        // In full and on standard output, so that it can be inspected or piped.
        for (target, listed) in found.iter().enumerate() {
            let bucket = &shared.target(target).bucket;
            let names = listed.objects.iter().map(|object| &object.name);
            for name in names.chain(&listed.folders) {
                println!("gs://{bucket}/{name}");
            }
        }
        return Ok(removal);
    }

    let deleting = Instant::now();
    let total = removal.objects.found + removal.folders.found;
    let (stop, stopped) = oneshot::channel();
    let reporter = tokio::spawn(report(Arc::clone(&shared), total, stopped));
    let handles: Vec<_> = found
        .into_iter()
        .enumerate()
        .map(|(target, listed)| {
            let shared = Arc::clone(&shared);
            tokio::spawn(async move { delete_target(&shared, target, listed).await })
        })
        .collect();
    for (target, handle) in handles.into_iter().enumerate() {
        let (objects, folders, finished) = handle.await?;
        // `found` was counted after listing.
        for (total, deletion) in [
            (&mut removal.objects, objects),
            (&mut removal.folders, folders),
        ] {
            total.deleted += deletion.deleted;
            total.changed += deletion.changed;
        }
        if let Err(error) = finished {
            failures.push(format!("{}: {error:#}", shared.target(target)));
        }
    }
    let _ = stop.send(());
    removal.peak_per_s = reporter.await?;
    removal.delete = deleting.elapsed();

    let stats = &shared.stats;
    removal.failed = stats.failed_deletions.load(Ordering::Relaxed);
    (removal.retries, removal.retry_causes) = stats.retry_totals();
    let concurrency = Concurrency::of(&shared.limiters);
    removal.limit_decreases = concurrency.decreases;
    removal.final_limit = concurrency.limit;
    if !failures.is_empty() {
        return Err(anyhow!("{}\n\n{removal}", failures.join("\n")));
    }
    Ok(removal)
}

/// Lists the objects and folders below the prefix of `target`.
async fn list_target(shared: &Arc<Shared>, target: usize) -> Result<Found> {
    let prefix = format!("{}/", shared.target(target).prefix);
    let (objects, folders) = tokio::join!(
        list_tree(shared, target, &prefix),
        list_folders(shared, target, &prefix)
    );
    let objects = objects?
        .iter()
        // A server that ignores `prefix` must not widen the deletion.
        .filter(|object| object.name.starts_with(&prefix))
        .filter_map(|object| Unmatched::of(shared, target, object))
        .collect();
    Ok(Found {
        objects,
        folders: folders?,
    })
}

/// Names from `start` (inclusive) to `end` (exclusive).
type Span = (String, String);

/// At most this many spans replace one that does not fit a page.
const FANOUT: usize = 16;

/// Every name below `prefix`, which ends with `/`, sorts before this.
fn end_of(prefix: &str) -> String {
    // `0` follows `/`.
    format!("{}0", prefix.strip_suffix('/').unwrap_or(prefix))
}

/// A span still to be listed, and the deepest folder (ending with `/`) that holds all of its names.
#[derive(Debug, PartialEq, Eq)]
struct Pending {
    span: Span,
    folder: String,
}

/// Lists objects or folders.
trait Lister: Clone + Send + Sync + 'static {
    type Item: Send + 'static;

    fn name(item: &Self::Item) -> &str;

    /// The first non-empty page in `span`, and the last name listed if more follow.
    fn page(
        &self,
        shared: &Shared,
        span: &Span,
    ) -> impl Future<Output = Result<(Vec<Self::Item>, Option<String>)>> + Send;

    /// What lies in `span` directly in `folder`, and the folders one level below it, ending with `/`.
    fn level(
        &self,
        shared: &Shared,
        folder: &str,
        span: &Span,
    ) -> impl Future<Output = Result<(Vec<Self::Item>, Vec<String>)>> + Send;
}

/// The folder directly in `folder` that holds `name`, ending with `/`.
fn child_of(folder: &str, name: &str) -> Option<String> {
    let rest = name.strip_prefix(folder)?;
    let slash = rest.find('/')?;
    Some(name[..folder.len() + slash + 1].to_owned())
}

/// How many spans to split the `children` of `folder` into, so that each fits about one page,
/// judged by how many children of `folder` the full first `page` covered.
fn groups(folder: &str, children: usize, page: &[&str]) -> usize {
    let below: Vec<&str> = page
        .iter()
        .copied()
        .filter(|name| name.starts_with(folder))
        .collect();
    let mut covered: Vec<String> = below
        .iter()
        .filter_map(|name| child_of(folder, name))
        .collect();
    covered.dedup();
    let groups = match (below.len(), covered.len()) {
        // Nothing to judge by.
        (0, _) | (_, 0) => FANOUT,
        (below, covered) => (children * below).div_ceil(covered * page.len()),
    };
    groups.clamp(2, FANOUT).min(children)
}

/// Splits `rest` at the `children` of `folder`, into `groups` spans of about as many children each.
fn split(rest: Span, folder: &str, children: &[String], groups: usize) -> Vec<Pending> {
    let mut bounds: Vec<&String> = (1..groups)
        .map(|group| &children[group * children.len() / groups])
        .filter(|bound| **bound > rest.0 && **bound < rest.1)
        .collect();
    bounds.dedup();
    let starts = std::iter::once(&rest.0).chain(bounds.iter().copied());
    let ends = bounds.iter().copied().chain([&rest.1]);
    starts
        .zip(ends)
        .map(|(start, end)| Pending {
            span: (start.clone(), end.clone()),
            folder: folder.to_owned(),
        })
        .collect()
}

/// Lists the first page of `pending`, and if more follow, splits the rest at the folders below it.
///
/// Descends while the rest lies in a single folder, so that large subtrees are split as deep as needed,
/// and small folders are listed together.
async fn list_span<L: Lister>(
    lister: L,
    shared: Arc<Shared>,
    pending: Pending,
) -> Result<(Vec<L::Item>, Vec<Pending>)> {
    let Pending {
        span: (start, end),
        mut folder,
    } = pending;
    let (mut found, last) = lister.page(&shared, &(start.clone(), end.clone())).await?;
    let Some(last) = last else {
        return Ok((found, Vec::new()));
    };
    // The rest starts with the last name listed, which is deduplicated later.
    if last <= start {
        bail!("listing from {start} did not advance");
    }
    let page: Vec<String> = found.iter().map(|item| L::name(item).to_owned()).collect();
    let page: Vec<&str> = page.iter().map(String::as_str).collect();
    let rest = (last, end);
    loop {
        let (direct, mut children) = lister.level(&shared, &folder, &rest).await?;
        found.extend(direct);
        // The child that the rest starts in sorts before it, so it may be missing.
        if let Some(first) = child_of(&folder, &rest.0)
            && !children.contains(&first)
        {
            children.insert(0, first);
        }
        match children.as_slice() {
            [] => return Ok((found, Vec::new())),
            [only] => folder = only.clone(),
            children => {
                let groups = groups(&folder, children.len(), &page);
                return Ok((found, split(rest, &folder, children, groups)));
            }
        }
    }
}

/// Lists everything below `prefix` concurrently within the limit of `target`.
async fn list_below<L: Lister>(
    shared: &Arc<Shared>,
    target: usize,
    prefix: &str,
    lister: L,
) -> Result<Vec<L::Item>> {
    let mut found = Vec::new();
    let mut pending = vec![Pending {
        span: (prefix.to_owned(), end_of(prefix)),
        folder: prefix.to_owned(),
    }];
    let mut failures = Vec::new();
    let mut tasks = JoinSet::new();
    loop {
        while tasks.len() < shared.limiters[target].limit() * 2
            && !shared.abort.load(Ordering::Relaxed)
            && let Some(next) = pending.pop()
        {
            tasks.spawn(list_span(lister.clone(), Arc::clone(shared), next));
        }
        let Some(joined) = tasks.join_next().await else {
            break;
        };
        match joined {
            Ok(Ok((items, rest))) => {
                found.extend(items);
                pending.extend(rest);
            }
            Ok(Err(error)) => failures.push(error),
            Err(error) => failures.push(anyhow!(error)),
        }
    }
    let finished = Finished::<()> {
        done: Vec::new(),
        failures,
    };
    finished.into_result(|failed| format!("listing failed for {failed} ranges"))?;
    // An aborted run leaves spans unlisted without failing any.
    if !pending.is_empty() {
        bail!("listing aborted");
    }
    Ok(found)
}

/// Lists the objects below the prefix of `target`.
#[derive(Clone)]
struct Objects {
    target: usize,
    prefix: Arc<str>,
}

impl Lister for Objects {
    type Item = Listed;

    fn name(item: &Listed) -> &str {
        &item.name
    }

    async fn page(
        &self,
        shared: &Shared,
        (start, end): &Span,
    ) -> Result<(Vec<Listed>, Option<String>)> {
        let range = Range {
            start: Some(start.clone()),
            end: Some(end.clone()),
        };
        let page = list_objects(shared, self.target, &self.prefix, &range, Pages::First).await?;
        let last = page
            .objects
            .last()
            .filter(|_| page.more)
            .map(|last| last.name.clone());
        Ok((page.objects, last))
    }

    async fn level(
        &self,
        shared: &Shared,
        folder: &str,
        (start, end): &Span,
    ) -> Result<(Vec<Listed>, Vec<String>)> {
        let range = Range {
            start: Some(start.clone()),
            end: Some(end.clone()),
        };
        let level = list_objects(shared, self.target, folder, &range, Pages::Level).await?;
        Ok((level.objects, level.prefixes))
    }
}

/// Lists every object below `prefix`.
async fn list_tree(shared: &Arc<Shared>, target: usize, prefix: &str) -> Result<Vec<Listed>> {
    let lister = Objects {
        target,
        prefix: Arc::from(prefix),
    };
    let mut objects = list_below(shared, target, prefix, lister).await?;
    objects.sort_by(|a, b| a.name.cmp(&b.name));
    objects.dedup_by(|a, b| a.name == b.name);
    Ok(objects)
}

#[derive(Deserialize)]
struct FolderPage {
    #[serde(default)]
    items: Vec<Folder>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct Folder {
    name: String,
}

fn folders_url(shared: &Shared, target: usize) -> Result<Url> {
    let mut url = shared.remote.base_url.clone();
    url.path_segments_mut()
        .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
        .pop_if_empty()
        .extend([
            "storage",
            "v1",
            "b",
            &shared.target(target).bucket,
            "folders",
        ]);
    Ok(url)
}

/// Lists the folders below `prefix` (including itself) in `span`, one level deep if `delimited`;
/// none without hierarchical namespace.
///
/// With `first_page`, stops at the first non-empty page, and returns the last folder listed if more follow.
async fn list_folder_span(
    shared: &Shared,
    target: usize,
    prefix: &str,
    (start, end): &Span,
    delimited: bool,
    first_page: bool,
) -> Result<(Vec<String>, Option<String>)> {
    let mut folders = Vec::new();
    let mut page_token: Option<String> = None;
    loop {
        let mut url = folders_url(shared, target)?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("prefix", prefix)
                .append_pair("startOffset", start)
                .append_pair("endOffset", end)
                .append_pair("fields", "items(name),nextPageToken")
                .append_pair("maxResults", &FOLDER_PAGE_SIZE.to_string());
            if delimited {
                query.append_pair("delimiter", "/");
            }
            if let Some(token) = &page_token {
                query.append_pair("pageToken", token);
            }
        }
        let request = || shared.remote.request(Method::GET, url.clone());
        shared.stats.listings.fetch_add(1, Ordering::Relaxed);
        let listed = send(shared, target, Operation::ListFolders, request)
            .await
            .context("cannot list folders")?;
        if !listed.status.is_success() {
            return Ok((Vec::new(), None));
        }
        let page: FolderPage =
            serde_json::from_slice(&listed.body).context("cannot parse folder listing")?;
        folders.extend(page.items.into_iter().map(|folder| folder.name));
        page_token = page.next_page_token;
        // A page may be empty although more follow.
        if page_token.is_none() || (first_page && !folders.is_empty()) {
            let last = folders.last().filter(|_| page_token.is_some()).cloned();
            return Ok((folders, last));
        }
    }
}

/// Lists the folders below the prefix of `target`.
#[derive(Clone)]
struct Folders {
    target: usize,
    prefix: Arc<str>,
}

impl Lister for Folders {
    type Item = String;

    fn name(item: &String) -> &str {
        item
    }

    async fn page(&self, shared: &Shared, span: &Span) -> Result<(Vec<String>, Option<String>)> {
        list_folder_span(shared, self.target, &self.prefix, span, false, true).await
    }

    async fn level(
        &self,
        shared: &Shared,
        folder: &str,
        span: &Span,
    ) -> Result<(Vec<String>, Vec<String>)> {
        let (folders, _) = list_folder_span(shared, self.target, folder, span, true, false).await?;
        // A level includes `folder` itself.
        let children = folders
            .iter()
            .filter(|child| *child != folder)
            .cloned()
            .collect();
        Ok((folders, children))
    }
}

/// Lists every folder below `prefix`, including itself; none without hierarchical namespace.
async fn list_folders(shared: &Arc<Shared>, target: usize, prefix: &str) -> Result<Vec<String>> {
    let lister = Folders {
        target,
        prefix: Arc::from(prefix),
    };
    let mut folders = list_below(shared, target, prefix, lister).await?;
    // A server that ignores `prefix` must not widen the deletion.
    folders.retain(|folder| folder.starts_with(prefix));
    folders.sort();
    folders.dedup();
    Ok(folders)
}

/// Whether a folder was deleted, or left alone because it was not empty.
enum Emptied {
    Gone,
    NotEmpty,
}

async fn delete_folder(shared: &Shared, target: usize, folder: &str) -> Result<Emptied> {
    let mut url = folders_url(shared, target)?;
    // One segment: the folder name with `/` encoded as `%2F`.
    url.path_segments_mut()
        .map_err(|()| anyhow!("endpoint cannot be a base URL"))?
        .push(folder);
    let accepted = send(shared, target, Operation::DeleteFolder, || {
        shared.remote.request(Method::DELETE, url.clone())
    })
    .await?;
    Ok(match accepted.status {
        StatusCode::CONFLICT => Emptied::NotEmpty,
        _ => Emptied::Gone,
    })
}

/// Deletes `folders` deepest first, as a folder can only be deleted once it is empty.
async fn delete_folders(
    shared: &Arc<Shared>,
    target: usize,
    folders: Vec<String>,
) -> (Deletion, Result<()>) {
    let mut deletion = Deletion {
        found: folders.len() as u64,
        ..Deletion::default()
    };
    let mut levels: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for folder in folders {
        levels
            .entry(folder.matches('/').count())
            .or_default()
            .push(folder);
    }
    for (_, level) in levels.into_iter().rev() {
        let total = level.len();
        let finished = run_all(shared, Some(target), level, |shared, folder| async move {
            let emptied = delete_folder(&shared, target, &folder).await;
            shared.stats.deleted(emptied.is_ok());
            let described = format!("gs://{}/{folder}", shared.target(target).bucket);
            if let Ok(Emptied::NotEmpty) = emptied {
                eprintln!("warning: not deleted {described}: not empty");
            }
            emptied.with_context(|| described)
        })
        .await;
        let (emptied, finished) =
            finished.partition(|failed| format!("{failed} of {total} folder deletions failed"));
        let not_empty = emptied
            .iter()
            .filter(|emptied| matches!(emptied, Emptied::NotEmpty))
            .count() as u64;
        deletion.changed += not_empty;
        deletion.deleted += emptied.len() as u64 - not_empty;
        // The folders above a failed one cannot be empty.
        if let Err(error) = finished {
            return (deletion, Err(error));
        }
        if emptied.len() != total {
            return (deletion, Err(anyhow!("aborted")));
        }
    }
    (deletion, Ok(()))
}

/// Deletes the objects of `target`, then, if all of them are gone, its folders.
async fn delete_target(
    shared: &Arc<Shared>,
    target: usize,
    found: Found,
) -> (Deletion, Deletion, Result<()>) {
    let (objects, finished) = delete_objects(shared, target, found.objects).await;
    if finished.is_err() {
        return (objects, Deletion::default(), finished);
    }
    let (folders, finished) = delete_folders(shared, target, found.folders).await;
    (objects, folders, finished)
}

/// Prints the deletions per second once per interval until stopped, and returns the peak rate.
async fn report(shared: Arc<Shared>, total: u64, mut stop: oneshot::Receiver<()>) -> f64 {
    let interval = shared.config.stats_interval;
    let stats = &shared.stats;
    let start = Instant::now();
    let (mut previous, mut previous_at) = (0, start);
    let mut peak: f64 = 0.0;
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await;
    loop {
        let stopping = tokio::select! {
            _ = ticker.tick() => false,
            _ = &mut stop => true,
        };
        let now = Instant::now();
        let window = now.duration_since(previous_at);
        // A final partial window is too short to give a meaningful rate.
        if !stopping || window >= interval / 2 {
            let done = stats.deletions.load(Ordering::Relaxed);
            let per_s = (done - previous) as f64 / window.as_secs_f64();
            peak = peak.max(per_s);
            let concurrency = Concurrency::of(&shared.limiters);
            println!(
                "[{:6.0}s] {done}/{total} deleted | {per_s:5.0} deletions/s | in flight {}/{} | retries {} | decreases {} | failed {}",
                now.duration_since(start).as_secs_f64(),
                concurrency.in_flight,
                concurrency.limit,
                stats.retry_totals().0,
                concurrency.decreases,
                stats.failed_deletions.load(Ordering::Relaxed)
            );
            (previous, previous_at) = (done, now);
        }
        if stopping {
            return peak;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_are_sized_to_fit_about_one_page() {
        struct Case {
            name: &'static str,
            children: usize,
            page: &'static [&'static str],
            expected: usize,
        }
        let cases = [
            Case {
                name: "page of 4 covered 2 children: 2 names per child",
                children: 10,
                page: &["p/a/1", "p/a/2", "p/b/1", "p/b/2"],
                expected: 5,
            },
            Case {
                name: "page of 4 covered 1 child",
                children: 100,
                page: &["p/a/1", "p/a/2", "p/a/3", "p/a/4"],
                expected: FANOUT,
            },
            Case {
                name: "small children are grouped",
                children: 3,
                page: &["p/a", "p/b/1", "p/c/1", "p/d/1"],
                expected: 2,
            },
            Case {
                name: "nothing to judge by",
                children: 40,
                page: &["q/a/1"],
                expected: FANOUT,
            },
            Case {
                name: "never more than the children",
                children: 2,
                page: &["q/a/1"],
                expected: 2,
            },
        ];
        for case in cases {
            let actual = groups("p/", case.children, case.page);
            assert_eq!(actual, case.expected, "{}", case.name);
        }
    }

    #[test]
    fn rest_is_split_at_groups_of_children() {
        struct Case {
            name: &'static str,
            rest: (&'static str, &'static str),
            children: usize,
            /// The starts of the spans after the first.
            bounds: &'static [&'static str],
        }
        let cases = [
            Case {
                name: "one span per child",
                rest: ("p/a/x", "p0"),
                children: 3,
                bounds: &["p/b/", "p/c/"],
            },
            Case {
                name: "at most FANOUT spans",
                rest: ("p/a/x", "p0"),
                children: 32,
                bounds: &[
                    "p/c/",
                    "p/e/",
                    "p/g/",
                    "p/i/",
                    "p/k/",
                    "p/m/",
                    "p/o/",
                    "p/q/",
                    "p/s/",
                    "p/u/",
                    "p/w/",
                    "p/y/",
                    "p/{/",
                    "p/}/",
                    "p/\u{7f}/",
                ],
            },
            Case {
                name: "bounds outside the rest are dropped",
                rest: ("p/b/x", "p/c/"),
                children: 3,
                bounds: &[],
            },
        ];
        for case in cases {
            let children: Vec<String> = (0..case.children)
                .map(|i| format!("p/{}/", char::from(b'a' + i as u8)))
                .collect();
            let rest = (case.rest.0.to_owned(), case.rest.1.to_owned());
            let spans = split(rest, "p/", &children, case.children.min(FANOUT));

            let starts: Vec<&str> = spans.iter().map(|p| p.span.0.as_str()).collect();
            let ends: Vec<&str> = spans.iter().map(|p| p.span.1.as_str()).collect();
            let expected_starts: Vec<&str> =
                [case.rest.0].iter().chain(case.bounds).copied().collect();
            let expected_ends: Vec<&str> =
                case.bounds.iter().chain([&case.rest.1]).copied().collect();
            assert_eq!(starts, expected_starts, "{}", case.name);
            assert_eq!(ends, expected_ends, "{}", case.name);
            assert!(spans.iter().all(|p| p.folder == "p/"), "{}", case.name);
        }
    }

    #[test]
    fn summary_reports_what_was_deleted_and_left_alone() {
        struct Case {
            name: &'static str,
            removal: Removal,
            expected: &'static [&'static str],
            absent: &'static [&'static str],
        }
        let found = |found, deleted, changed| Deletion {
            found,
            deleted,
            changed,
        };
        let cases = [
            Case {
                name: "deleted",
                removal: Removal {
                    objects: found(10, 10, 0),
                    folders: found(3, 3, 0),
                    list: Duration::from_millis(1200),
                    delete: Duration::from_secs(2),
                    targets: 1,
                    ..Removal::default()
                },
                expected: &[
                    "Deleted 10 objects and 3 folders (0 failed) in 2.0s",
                    "average: 6 deletions/s",
                    "list:    1.2s listing 10 objects and 3 folders in 0 requests",
                ],
                absent: &["under", "replaced", "not empty", "dry run"],
            },
            Case {
                name: "left alone",
                removal: Removal {
                    objects: found(10, 8, 2),
                    folders: found(3, 2, 1),
                    failed: 0,
                    targets: 4,
                    ..Removal::default()
                },
                expected: &[
                    "Deleted 8 objects and 2 folders under 4 prefixes (0 failed)",
                    "replaced: 2 objects since listing, not deleted",
                    "not empty: 1 folders, not deleted",
                ],
                absent: &["dry run"],
            },
            Case {
                name: "dry run",
                removal: Removal {
                    objects: found(10, 0, 0),
                    folders: found(3, 0, 0),
                    list: Duration::from_millis(1200),
                    dry_run: true,
                    targets: 2,
                    ..Removal::default()
                },
                expected: &[
                    "Would delete 10 objects and 3 folders under 2 prefixes (dry run)",
                    "list:    1.2s listing, 0 requests",
                ],
                absent: &["Deleted", "retries"],
            },
        ];
        for case in cases {
            let text = case.removal.to_string();
            for expected in case.expected {
                assert!(text.contains(expected), "{}: {text}", case.name);
            }
            for absent in case.absent {
                assert!(!text.contains(absent), "{}: {text}", case.name);
            }
        }
    }
}
