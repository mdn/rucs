use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow, bail};
use walkdir::WalkDir;

pub(crate) struct Found {
    pub(crate) path: PathBuf,
    pub(crate) key: String,
}

pub(crate) fn collect_files(source: &Path) -> Result<Vec<Found>> {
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
        files.push(Found {
            path: entry.into_path(),
            key,
        });
    }
    Ok(files)
}
