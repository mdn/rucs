# rucs

Rust Cloud Storage uploader: uploads a directory to Google Cloud Storage and adapts concurrency to API backpressure.

- Uploads each file (following symlinks) with one `PUT`, without preconditions, so retries are idempotent.
- Uploads in random order to avoid `429 SlowDown` on sequential keys.
- Reads and compresses files on all CPU cores (zstd level 3 by default, `--gzip-level` for gzip), skipping already-compressed formats.
- Sends the CRC32C of each stored body (`x-goog-hash`), so Cloud Storage rejects corrupted uploads; `--no-crc32c` disables it.
- Grows concurrency after an error-free window, cuts it to 3/4 (at most once per 3 s) on 408/409/412/429/5xx responses, timeouts, and connection resets.
- Retries each object with jittered exponential backoff, honouring `Retry-After`, and aborts on 401/403/404.
- Reports files/s and MB/s every few seconds, optionally as CSV via `--stats-file`.

## Usage

```sh
rucs <source-dir> gs://<bucket>/<prefix> --cache-control "public, max-age=3600" --stats-file stats.csv
```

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
