# rucs

Rust Uploader for Cloud Storage: uploads a directory to Google Cloud Storage.

- Uploads each file with one `PUT` per attempt.
- Mixes folders randomly to avoid `429 SlowDown` on sequential keys, and uploads the largest file of each folder first (`--order large-seed`), so that concurrent writes into a new folder rarely fail with `409 FolderAlreadyExists`. `--order seed|spread|random` select other sequences.
- With `--zstd-level` or `--gzip-level`, compresses files on all CPU cores, skipping already-compressed formats. Files are stored as they are by default.
- Sends the CRC32C of each stored body (`x-goog-hash`), so Cloud Storage rejects corrupted uploads; `--no-crc32c` disables it.
- Grows concurrency after an error-free window, cuts it to 3/4 (at most once per 3 s) on 408/412/429/5xx responses, timeouts, and connection resets. `409 FolderAlreadyExists` (a lost race to create the same parent folder) is retried without a cut.
- Retries each object with jittered exponential backoff, honouring `Retry-After`, and aborts on 401/403/404.
- With `--delete-unmatched-destination-objects`, deletes the objects at the destination that were not uploaded, but only after every upload succeeded (see below).
- Reports files/s and MB/s every few seconds, optionally as JSON Lines via `--stats-file`.

## Usage

```sh
rucs rsync -r <source-dir> gs://<bucket>/<prefix> --cache-control "public, max-age=3600" --stats-file stats.jsonl
```

`rucs rsync` takes its arguments from `gcloud storage rsync`, and rejects those it does not support: `-r` is required, the source must be a local directory, and the destination a `gs://` URL.

`--dry-run` uploads and deletes nothing, and reports how many files would be uploaded.

### Deleting unmatched objects

```sh
rucs rsync -r <source-dir> gs://<bucket>/<prefix> --delete-unmatched-destination-objects --keep-unmatched static/
```

After a fully successful upload, `--delete-unmatched-destination-objects` lists the destination (the prefix, or the whole bucket without one) and deletes every object whose key was not uploaded. With `--dry-run`, every object that would be deleted is listed on standard output, one per line; otherwise only the first 20 are listed, on standard error.

- `--keep-unmatched <PREFIX>` (repeatable, not a `gcloud storage rsync` option) protects objects below a prefix relative to the destination, matched at path segment boundaries (`static` keeps `static/a.js`, not `static-old/a.js`). Files in the source below a kept prefix are still uploaded and overwrite existing objects.
- Each `DELETE` sends the listed generation as `x-goog-if-generation-match`, so an object replaced after listing survives, and is reported with a warning.
- Folder placeholder objects (names ending in `/`) are never deleted, nor are objects whose names cannot be addressed in a request URL (such as those with a `.` or `..` segment, or a tab), which are reported with a warning.
- If listing fails, the upload still completes, nothing is deleted, and the run exits with 1.
- Do not run two deployments to the same destination prefix at the same time. Wait for one to finish before starting the next.

See `rucs rsync --help` for all options.

### Authentication and permissions

The OAuth access token comes from `GCS_ACCESS_TOKEN`, falling back to `gcloud auth print-access-token`. Prefer the environment variable over `--token`, which is visible in the process list.

The token is not refreshed: access tokens usually expire after one hour, and a run that outlasts its token aborts on the first `401`.

Uploading needs `storage.objects.create`, plus `storage.objects.delete` to overwrite existing objects. `--delete-unmatched-destination-objects` also needs `storage.objects.list`. The `roles/storage.objectUser` role covers all of them.

### Output and exit status

Progress samples, the dry-run list of unmatched objects and the final summary go to standard output, errors and the first retry of each kind to standard error.

| Exit status | Meaning                                                                                           |
| ----------- | ------------------------------------------------------------------------------------------------- |
| `0`         | Every file was uploaded, and every unmatched object deleted if requested.                         |
| `1`         | An upload or deletion failed, or the input was invalid. Nothing is deleted after a failed upload. |
| `2`         | The command line could not be parsed.                                                             |

## Limitations

- Unlike `gcloud storage rsync`, `rucs rsync` does not compare the source with the destination: every run uploads every file. It is meant for deployments that replace a whole prefix.
- Every regular file below the source is uploaded, including dotfiles. Symlinks below the source are skipped, whether they point to files or directories.
- Each file is read into memory and sent in one request, and up to twice the concurrency limit of prepared files are held at once. This suits many small files, not multi-gigabyte ones.
- Cloud Storage only decompresses gzip on the fly ([decompressive transcoding](https://cloud.google.com/storage/docs/transcoding)). Objects stored with `Content-Encoding: zstd` (`--zstd-level`) are served as stored, so every client must accept zstd; use `--gzip-level` otherwise.
- File names must be valid UTF-8, and must not contain tabs or line breaks.

Only the command-line interface is supported. The `rucs` crate exposes no stable Rust API.

## Development

```sh
cargo build --locked
cargo test --locked
```

The tests run against an in-process mock of the Cloud Storage API, so they need neither credentials nor network access. To try a build against a real bucket:

```sh
cargo run --locked -- rsync -r <source-dir> gs://<bucket>/<prefix>
```

Optionally, run `lefthook install` to run the checks before each commit and push.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a security issue, follow [SECURITY.md](SECURITY.md).

## License

[MPL-2.0](LICENSE)
