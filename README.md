# rucs

Rust Uploader for Cloud Storage: uploads a directory or single files to Google Cloud Storage, and deletes prefixes.

- Uploads each file with one `PUT` per attempt.
- Mixes folders randomly to avoid `429 SlowDown` on sequential keys, and uploads the largest file of each folder first (`--order large-seed`), so that concurrent writes into a new folder rarely fail with `409 FolderAlreadyExists`. `--order seed|spread|random` select other sequences.
- With `--zstd-level` or `--gzip-level`, compresses files on all CPU cores, skipping already-compressed formats. Files are stored as they are by default.
- Sends the CRC32C of each stored body (`x-goog-hash`), so Cloud Storage rejects corrupted uploads; `--no-crc32c` disables it.
- Grows concurrency after an error-free window, cuts it to 3/4 (at most once per 3 s) on 408/412/429/5xx responses, timeouts, and connection resets. `409 FolderAlreadyExists` (a lost race to create the same parent folder) is retried without a cut.
- Retries each object with jittered exponential backoff, honouring `Retry-After`, and aborts on 401/403/404.
- With `--delete-unmatched-destination-objects`, deletes the objects at the destination that were not uploaded, but only after every upload succeeded (see below).
- With `--skip-unchanged`, skips files that the destination already holds unchanged (see below).
- Reports files/s and MB/s every few seconds, optionally as JSON Lines via `--stats-file`.
- Uploads to several destinations at once, reading and compressing each file only once (see below).
- `rucs rm -r` deletes every object below one or more prefixes concurrently, and then their folders in buckets with hierarchical namespace (see below).

## Usage

```sh
rucs rsync -r <source-dir> gs://<bucket>/<prefix> --cache-control "public, max-age=3600" --stats-file stats.jsonl
```

`rucs rsync` takes its arguments from `gcloud storage rsync`, and rejects those it does not support: `-r` is required, the source must be a local directory, and the destination a `gs://` URL.

`--dry-run` uploads and deletes nothing, and reports how many files would be uploaded.

### Uploading to several destinations

```sh
rucs rsync -r <source-dir> gs://<bucket-1>/<prefix> gs://<bucket-2>/<prefix>
```

Unlike `gcloud storage rsync`, `rucs rsync` accepts more than one destination, for example one bucket per region. Each file is read, compressed and checksummed once, and then sent to every destination.

- Every option applies to each destination, and `--skip-unchanged` compares each file with the listing of each destination separately.
- Each destination adapts its own concurrency limit within `--min-concurrency` and `--max-concurrency`, as backpressure is per bucket. Progress samples, `--stats-file` and the summary add up the files, bytes and concurrency of all destinations.
- With `--delete-unmatched-destination-objects`, nothing is deleted in any destination unless every file reached every destination.
- A `401`, `403` or `404` from any destination aborts the uploads to all of them.
- Destinations must not overlap: the same bucket is only accepted with prefixes that are not below one another.
- With several destinations, messages and the dry-run list of unmatched objects name objects as `gs://<bucket>/<object>`.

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

### Skipping unchanged files

```sh
rucs rsync -r <source-dir> gs://<bucket>/<prefix> --skip-unchanged
```

`--skip-unchanged` lists the destination before uploading, and skips each file whose object has the same size and CRC32C of the stored body, `Content-Encoding`, `Content-Type` and `Cache-Control`. Any other file is uploaded as usual, including one that is missing from the listing or listed without a CRC32C.

- The size and CRC32C are those of the stored body, so changing `--gzip-level` or `--zstd-level` uploads the compressed files again.
- It works for a whole bucket too, and with `--no-crc32c`, which only stops sending the CRC32C, not computing it for the comparison.
- It needs `storage.objects.list`. If listing fails, a warning is printed and every file is uploaded; with `--delete-unmatched-destination-objects`, the run then fails after the upload, as it does when that listing fails without `--skip-unchanged`.
- Together with `--delete-unmatched-destination-objects`, the one listing is reused to find the unmatched objects.
- The summary shows the skipped files on an `unchanged:` line, which is not counted as uploaded files or bytes. With `--dry-run`, files are read and compared, but nothing is sent: the summary reports how many files would be uploaded and how many are unchanged.

### Copying files

```sh
rucs cp <file> gs://<bucket>/<object>
rucs cp <file>... gs://<bucket>/<prefix>/
rucs cp <file>... gs://<bucket-1>/<prefix>/ gs://<bucket-2>/<prefix>/
```

`rucs cp` uploads single files, with the options of `rucs rsync` except those for deleting, `--skip-unchanged` and `--dry-run`. It takes its arguments from `gcloud storage cp`, and rejects directories (use `rucs rsync -r`) and sources that are not local files.

- A destination that ends with `/`, or names only a bucket, keeps each file's name.
- Any other destination is the object name of a single file. Unlike `gcloud storage cp`, this does not depend on whether objects already exist below that name.
- The `Content-Type` follows the object name.
- Like `rucs rsync`, it uploads to several destinations at once: the trailing `gs://` arguments are the destinations. They must not overlap, and must name the objects alike (all ending with `/`, or all naming the same object).

See `rucs cp --help` for all options.

### Deleting objects

```sh
rucs rm -r gs://<bucket>/<prefix> --dry-run
rucs rm -r gs://<bucket-1>/<prefix> gs://<bucket-2>/<prefix>
```

`rucs rm` deletes every object below each `<prefix>/`, like `gcloud storage rm --recursive`, but faster. It takes the request options of `rucs rsync` (`--concurrency`, `--max-attempts`, `--timeout` and so on).

- `-r` and a prefix are required: it never deletes a whole bucket or single objects, and does not expand wildcards. Prefixes must not overlap.
- The prefix is matched at a path segment boundary: `gs://<bucket>/a` deletes `a/index.html`, but neither `a-old/index.html` nor an object named `a`.
- Every prefix is listed first, objects and folders alike, in name ranges (`startOffset`/`endOffset`) that are listed concurrently. A range that does not fit one page of 1,000 names is split at the folders one level below (`delimiter=/`), descending while only one folder remains, into ranges that each fit about one page. Large subtrees are split as deep as needed, and small folders are listed together, so that listing needs little more than one request per page. Nothing is deleted anywhere unless every prefix was listed.
- Each `DELETE` sends the listed generation as `x-goog-if-generation-match`, so an object replaced after listing survives, and is reported with a warning. One that is already gone counts as deleted.
- In buckets with [hierarchical namespace](https://cloud.google.com/storage/docs/hns-overview), deleting objects leaves their folders behind. Once every object of a prefix is deleted, `rucs rm` deletes its folders too, deepest first, including the prefix folder itself. A folder that is not empty by then (`409`) is left alone and reported with a warning. In other buckets, the folders API answers `400`, and there are no folders to delete.
- `--dry-run` deletes nothing: it lists every object and folder that would be deleted on standard output, as `gs://<bucket>/<name>`, one per line (folders end with `/`).
- Progress samples report the deletions per second, and the summary the objects and folders deleted, replaced, left alone and failed, and the listing requests sent. Listing requests are billed as Class A operations, while deleting objects and folders is free.
- In buckets with hierarchical namespace, [`folders.deleteRecursive`](https://cloud.google.com/storage/docs/json_api/v1/folders/deleteRecursive) deletes a whole folder on the server instead, with one request. It took several times as long as `rucs rm` for the same objects and reports no progress, but nothing has to keep running while it does.

See `rucs rm --help` for all options.

### Authentication and permissions

The OAuth access token comes from `GCS_ACCESS_TOKEN`, falling back to `gcloud auth print-access-token`. Prefer the environment variable over `--token`, which is visible in the process list.

The `gcloud` token is only used for the default endpoint. With a custom `--endpoint`, `--token` or `GCS_ACCESS_TOKEN` is required, so that the token of `gcloud` is never sent elsewhere. A custom endpoint must use `https`, except for loopback hosts (`localhost`, `127.0.0.0/8`, `::1`), which may use `http` for local emulators.

The token is not refreshed: access tokens usually expire after one hour, and a run that outlasts its token aborts on the first `401`.

Uploading needs `storage.objects.create`, plus `storage.objects.delete` to overwrite existing objects. `--delete-unmatched-destination-objects` and `--skip-unchanged` also need `storage.objects.list`. The `roles/storage.objectUser` role covers all of them.

`rucs rm` needs `storage.objects.list` and `storage.objects.delete`, plus `storage.folders.list` and `storage.folders.delete` in buckets with hierarchical namespace. `roles/storage.objectUser` and `roles/storage.objectAdmin` both cover them. It does not read the bucket metadata (`storage.buckets.get`, which neither role grants), but tells the namespace from the answer of the folders API.

### Output and exit status

Progress samples, the dry-run list of objects to delete and the final summary go to standard output, errors, warnings and the first retry of each kind to standard error.

| Exit status | Meaning                                                                                                                                                        |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0`         | Every file was uploaded, and every unmatched object deleted if requested. With `rucs rm`, every listed object and folder was deleted or left alone as reported. |
| `1`         | An upload, listing or deletion failed, or the input was invalid. Nothing is deleted after a failed upload, or by `rucs rm` after a failed listing.             |
| `2`         | The command line could not be parsed.                                                                                                                          |

## Limitations

- Unlike `gcloud storage rsync`, `rucs rsync` does not compare the source with the destination: every run uploads every file unless `--skip-unchanged` skips those whose object is unchanged. It is meant for deployments that replace a whole prefix.
- `--skip-unchanged` relies on the 32-bit CRC32C: a changed file whose stored body has the same size and CRC32C as its object, and the same metadata, is skipped. For an arbitrary change the chance is about 1 in 4 billion.
- Every regular file below the source is uploaded, including dotfiles. Symlinks below the source are skipped, whether they point to files or directories.
- Each file is read into memory and sent in one request, and up to twice the concurrency limit of prepared files are held at once. This suits many small files, not multi-gigabyte ones.
- Cloud Storage only decompresses gzip on the fly ([decompressive transcoding](https://cloud.google.com/storage/docs/transcoding)). Objects stored with `Content-Encoding: zstd` (`--zstd-level`) are served as stored, so every client must accept zstd; use `--gzip-level` otherwise.
- File names must be valid UTF-8, and must not contain tabs or line breaks.

Only the command-line interface is supported. The `rucs` crate exposes no stable Rust API.

## Installation

From crates.io:

```sh
cargo install rucs
```

From npm (the binary ships in a per-platform optional dependency, e.g. `@mdn/rucs-linux-x64`):

```sh
npx @mdn/rucs rsync -r <source-dir> gs://<bucket>/<prefix>
```

Set `RUCS_BINARY_PATH` to use a different binary. See [`rucs-npm`](rucs-npm/README.md) for the package layout.

## Development

```sh
cargo build --locked
cargo test --locked
```

The tests run against an in-process mock of the Cloud Storage API, so they need neither credentials nor network access. To try a build against a real bucket:

```sh
cargo run --locked -- rsync -r <source-dir> gs://<bucket>/<prefix>
```

To test the npm wrapper, run `npm test` in `rucs-npm/`.

Optionally, run `lefthook install` to run the checks before each commit and push.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a security issue, follow [SECURITY.md](SECURITY.md).

## License

[MPL-2.0](LICENSE)
