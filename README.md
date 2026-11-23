# rucs

Rust Uploader for Cloud Storage: uploads a directory to Google Cloud Storage.

- Uploads each file (following symlinks) with one `PUT`, without preconditions, so retries are idempotent.
- Mixes folders randomly to avoid `429 SlowDown` on sequential keys, and uploads the largest file of each folder first (`--order large-seed`), so that concurrent writes into a new folder rarely fail with `409 FolderAlreadyExists`. `--order seed|spread|random` select other sequences.
- Reads and compresses files on all CPU cores (zstd level 3 by default, `--gzip-level` for gzip), skipping already-compressed formats.
- Sends the CRC32C of each stored body (`x-goog-hash`), so Cloud Storage rejects corrupted uploads; `--no-crc32c` disables it.
- Grows concurrency after an error-free window, cuts it to 3/4 (at most once per 3 s) on 408/412/429/5xx responses, timeouts, and connection resets. `409 FolderAlreadyExists` (a lost race to create the same parent folder) is retried without a cut.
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

See `rucs --help` for all options.

### Authentication and permissions

The OAuth access token comes from `GCS_ACCESS_TOKEN`, falling back to `gcloud auth print-access-token`. Prefer the environment variable over `--token`, which is visible in the process list.

The token is not refreshed: access tokens usually expire after one hour, and a run that outlasts its token aborts on the first `401`.

Uploading needs `storage.objects.create`, plus `storage.objects.delete` to overwrite existing objects. `--delete-obsolete` also needs `storage.objects.list`. The `roles/storage.objectUser` role covers all of them.

### Output and exit status

Progress samples and the final summary go to standard output, errors and the first retry of each kind to standard error.

| Exit status | Meaning                                                                                           |
| ----------- | ------------------------------------------------------------------------------------------------- |
| `0`         | Every file was uploaded, and every obsolete object deleted if requested.                          |
| `1`         | An upload or deletion failed, or the input was invalid. Nothing is deleted after a failed upload. |
| `2`         | The command line could not be parsed.                                                             |

## Limitations

- rucs does not compare the source with the destination: every run uploads every file. Unlike `gcloud storage rsync`, it is meant for deployments that replace a whole prefix.
- Every regular file below the source is uploaded, including dotfiles. Symlinks are followed, also to targets outside the source directory.
- Each file is read into memory and sent in one request, and up to twice the concurrency limit of prepared files are held at once. This suits many small files, not multi-gigabyte ones.
- Cloud Storage only decompresses gzip on the fly ([decompressive transcoding](https://cloud.google.com/storage/docs/transcoding)). Objects stored with `Content-Encoding: zstd` (the default) are served as stored, so every client must accept zstd; use `--gzip-level` otherwise.
- File names must be valid UTF-8.

Only the command-line interface is supported. The `rucs` crate exposes no stable Rust API.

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

## Development

```sh
cargo build --locked
cargo test --locked
```

The tests run against an in-process mock of the Cloud Storage API, so they need neither credentials nor network access. To try a build against a real bucket:

```sh
cargo run --locked -- <source-dir> gs://<bucket>/<prefix>
```

To test the npm wrapper, run `npm test` in `rucs-npm/`.

Optionally, run `lefthook install` to run the checks before each commit and push.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a security issue, follow [SECURITY.md](SECURITY.md).

## License

[MPL-2.0](LICENSE)
