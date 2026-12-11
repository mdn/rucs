use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use walkdir::WalkDir;

pub(crate) struct Found {
    pub(crate) path: PathBuf,
    pub(crate) key: String,
    /// 0 unless sizes were asked for.
    pub(crate) size: u64,
}

/// The part of `key` before its last `/`, empty at the root.
pub(crate) fn folder(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(folder, _)| folder)
}

pub(crate) fn named_files(files: &[(PathBuf, String)]) -> Result<Vec<Found>> {
    files
        .iter()
        .map(|(path, key)| {
            let metadata = std::fs::metadata(path)
                .with_context(|| format!("cannot read {}", path.display()))?;
            if metadata.is_dir() {
                bail!(
                    "{} is a directory; use `rucs rsync -r` to upload directories",
                    path.display()
                );
            }
            Ok(Found {
                path: path.clone(),
                key: key.clone(),
                size: metadata.len(),
            })
        })
        .collect()
}

pub(crate) fn collect_files(source: &Path, sizes: bool) -> Result<Vec<Found>> {
    if !source.is_dir() {
        bail!("{} is not a directory", source.display());
    }
    let mut files = Vec::new();
    for entry in WalkDir::new(source).follow_links(false) {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let relative = entry.path().strip_prefix(source)?;
        let key = relative
            .components()
            .map(|component| {
                component
                    .as_os_str()
                    .to_str()
                    .ok_or_else(|| anyhow!("non-UTF-8 path {}", entry.path().display()))
            })
            .collect::<Result<Vec<_>>>()?
            .join("/");
        let size = if sizes { entry.metadata()?.len() } else { 0 };
        files.push(Found {
            path: entry.into_path(),
            key,
            size,
        });
    }
    Ok(files)
}
