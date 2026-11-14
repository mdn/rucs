# rucs

Rust Cloud Storage uploader: uploads a directory to Google Cloud Storage and adapts concurrency to API backpressure.

- Uploads each file (following symlinks) with one `PUT`, without preconditions, so retries are idempotent.
- Uploads in random order to avoid `429 SlowDown` on sequential keys.
- With `--order seed|large-seed|small-seed|shallow-seed|deep-seed|spread`, keeps the files of one folder apart, to avoid `409 FolderAlreadyExists` from concurrent writes into a new folder (experimental; the default is `random`).
- Reads and compresses files on all CPU cores (zstd level 3 by default, `--gzip-level` for gzip), skipping already-compressed formats.
- Sends the CRC32C of each stored body (`x-goog-hash`), so Cloud Storage rejects corrupted uploads; `--no-crc32c` disables it.
- Grows concurrency after an error-free window, cuts it to 3/4 (at most once per 3 s) on 408/409/412/429/5xx responses, timeouts, and connection resets. With `--no-cut-on-conflict`, `409 FolderAlreadyExists` (a lost race to create the same parent folder) is retried without a cut.
- Retries each object with jittered exponential backoff, honouring `Retry-After`, and aborts on 401/403/404.
- With `--delete-obsolete`, deletes the objects under the destination prefix that were not uploaded, but only after every upload succeeded (see below).
- Reports files/s and MB/s every few seconds, optionally as CSV via `--stats-file`.

## Usage

```sh
rucs <source-dir> gs://<bucket>/<prefix> --cache-control "public, max-age=3600" --stats-file stats.csv
```

### Deleting obsolete objects

```sh
rucs <source-dir> gs://<bucket>/<prefix> --delete-obsolete --keep static/
```

After a fully successful upload, `--delete-obsolete` lists the destination prefix and deletes every object whose key was not uploaded, like `rsync --delete`. It requires a non-empty prefix.

- `--keep <prefix>` (repeatable) protects objects below a prefix relative to the destination, matched at path segment boundaries (`static` keeps `static/a.js`, not `static-old/a.js`).
- `--dry-run` only lists what would be deleted.
- Each `DELETE` sends the listed generation as `x-goog-if-generation-match`, so an object replaced after listing survives. One that is already gone counts as deleted.
- Folder placeholder objects (names ending in `/`) are never deleted.
- Deleting does not coordinate with other writers to the same prefix; serialize deployments.

The access token comes from `GCS_ACCESS_TOKEN`, falling back to `gcloud auth print-access-token`. See `rucs --help` for all options.

## Installation

From crates.io:

```sh
cargo install rucs
```

From npm (the binary ships in a per-platform optional dependency, e.g. `@mdn/rucs-linux-x64`):

```sh
npx @mdn/rucs <source-dir> gs://<bucket>/<prefix>
```

Set `RUCS_BINARY_PATH` to use a different binary. See [`rucs-npm`](rucs-npm/README.md) for the package layout.

## License

[MPL-2.0](LICENSE)
