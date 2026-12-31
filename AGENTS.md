# AGENTS.md

`rucs` is a CLI that uploads directories and files to Google Cloud Storage. See `README.md` for usage and the development commands.

## Checks

Always pass `--locked`. Besides `cargo test --locked`, CI (`.github/workflows/test.yml`) requires:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps
cargo package --locked
```

Changes in `rucs-npm/` also need `npm test` and `npm pack --dry-run` there.

Tests run on Linux, macOS and Windows, so keep paths and process handling portable (gate Unix-only tests with `#[cfg(unix)]`).

Do not run `rucs` against a real bucket unless asked to: it falls back to `gcloud` credentials, and `--delete-unmatched-destination-objects` deletes objects.

## Invariants

- Unmatched objects are deleted only after a fully successful upload.
- Every request goes through `request::send` with an `Operation` (limiter, retries, abort), and every object URL through `object_url`, which rejects names that would address a different object. Deletion relies on both.
- Once `abort` is set, `run_all` silently stops spawning, so callers must check that all of their items ran (as `list_destination` does).
- Standard output carries only progress samples, the dry-run list of unmatched objects and the summary; everything else goes to standard error.

## Documentation

- Update `README.md` (also the crates.io readme) with any change in behavior, and the doc comments in `src/main.rs` (the `--help` text) with any change to an option.
- Options take their names and meaning from `gcloud storage rsync` / `cp`; say so in the README where one is not a gcloud option or differs.

## Tests

- Integration tests run against the in-process mock of Cloud Storage in `tests/common/mod.rs`. Add fault-injection knobs to its `Bucket` instead of building a new mock.

## Releases

- Do not edit versions or `CHANGELOG.md` by hand: release-please maintains them, including the versions in `rucs-npm/package.json`.
- PRs are squash-merged, so the PR title decides the release: `feat`, `fix` and `chore` appear in the changelog and each triggers a release, while other types (including `perf`) do neither. Use `feat` or `fix` for changes users of the CLI notice, `chore` for other changes to what ships (such as dependency bumps), and other types for the rest.
- The targets in `rucs-npm/scripts/targets.mjs` must match the matrix in `.github/workflows/_build-binaries.yml` and the `optionalDependencies` in `rucs-npm/package.json`.
