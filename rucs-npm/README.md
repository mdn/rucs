# rucs on npm

This exposes [rucs](https://github.com/mdn/rucs) in the npm world.

## Package layout

`@mdn/rucs` contains only the JavaScript wrapper. The binary ships in one package per platform (e.g. `@mdn/rucs-darwin-arm64`, `@mdn/rucs-linux-x64`), listed as `optionalDependencies` and restricted via `os`/`cpu`, so npm installs only the one matching the current platform. The wrapper resolves the binary from that package at runtime.

Set `RUCS_BINARY_PATH` to use a different binary, e.g. a local debug build.

## Local development

From `rucs-npm/`, after `cargo build --release` at the repo root:

```sh
npm run prepare-platform-packages  # writes npm/<platform>-<arch>/
cp ../target/release/rucs npm/darwin-arm64/bin/rucs  # pick your platform
(cd npm/darwin-arm64 && npm pack)
npm pack
```

## Releasing

Merging the release-please PR creates a GitHub release. That builds the binaries for all platforms and dispatches `publish-npm.yml` on the release tag, which publishes the platform packages, then `@mdn/rucs`, with provenance. It also dispatches `publish-crate.yml` on the release tag, which publishes to crates.io via trusted publishing.

If publishing to npm fails because of the workflow itself, fix it on `main` and run `publish-npm.yml` there with the release tag as `recovery_tag`. The `npm` environment therefore allows `main` in addition to `v*` tags.
