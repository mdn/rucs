# Changelog

## 0.1.0 (2026-11-19)


### ⚠ BREAKING CHANGES

* **upload:** `--no-cut-on-conflict` is removed; its behaviour is now the default.
* **upload:** the default order is `large-seed` instead of `random`.

### Features

* add `rucs` crate + `@mdn/rucs` npm package ([8882b20](https://github.com/mdn/rucs/commit/8882b20b63c8cca14ab7f2f609d2cbbf8acbcff1))
* **cli:** default to zstd level 3 ([964b1f2](https://github.com/mdn/rucs/commit/964b1f21ea1d3270d48728be08ad1dad78738556))
* **upload:** add `--delete-obsolete` + `--keep` + `--dry-run` ([46fc83d](https://github.com/mdn/rucs/commit/46fc83decd87cd33c010fe5e8680b7fa8a9fb33c))
* **upload:** add `--no-cut-on-conflict` ([ce58627](https://github.com/mdn/rucs/commit/ce58627102ce56c404e88c64e09dbec3c152ce7a))
* **upload:** add `--order small-seed` ([e66a950](https://github.com/mdn/rucs/commit/e66a9506146740757c678a37b502cd259231e982))
* **upload:** add `--order` to keep files of one folder apart ([a52441a](https://github.com/mdn/rucs/commit/a52441a37d51fd3c8d101f61c4242538e502e697))
* **upload:** add `--zstd-level` + switch gzip to `zlib-rs` ([9ee8ea4](https://github.com/mdn/rucs/commit/9ee8ea4a7e4ec1876c7d7a9c29af89e316edd6b3))
* **upload:** default to `--order large-seed` + drop unused orders ([3c3eac3](https://github.com/mdn/rucs/commit/3c3eac358d9d532e5433ee8c8678cf499ec77d9e))
* **upload:** never cut concurrency on `409 FolderAlreadyExists` ([6d15050](https://github.com/mdn/rucs/commit/6d15050a3d92858e0171b9510fd66294068ea20e))
* **upload:** report collect, list and delete durations ([d64cde6](https://github.com/mdn/rucs/commit/d64cde62ae05e49be7463f79417fe14f8b840398))
* **upload:** send CRC32C so Cloud Storage verifies uploads ([d554396](https://github.com/mdn/rucs/commit/d55439689c33ae23c1f9e030dd15618166fa5666))


### Bug Fixes

* **cli:** redact token in `Debug` + use `gcloud.cmd` on Windows + reject ambiguous prefixes ([2ca4559](https://github.com/mdn/rucs/commit/2ca4559d42091f81784dc4cc2e4a217c3714df93))
* **cli:** validate options + ignore empty token ([376144d](https://github.com/mdn/rucs/commit/376144d5a2d568147ea8dd56d137095234199c30))
* **conflicts:** forget folders without recent writers ([06e2213](https://github.com/mdn/rucs/commit/06e2213bd8dea9af592bd3b66e1b9136aff1d056))
* **npm:** never exit 0 when binary is ended by signal ([db00575](https://github.com/mdn/rucs/commit/db00575176257ce122d46066f1a4907eb97a54f2))
* **npm:** report spawn errors + forward signals ([de502ee](https://github.com/mdn/rucs/commit/de502ee5796ce6eb7a00534860f1ca14c62e4ce4))
* **upload:** bound buffered payloads by current limit ([2e36ed2](https://github.com/mdn/rucs/commit/2e36ed20098a9b568bd88d64e3f4b54f21ce0a06))
* **upload:** fail fast on bad input + bucket errors ([0171d7d](https://github.com/mdn/rucs/commit/0171d7d22d3f2d3fb94dc05d9bdc453bff1ba94c))
* **upload:** follow symlinks ([c712d89](https://github.com/mdn/rucs/commit/c712d89dcf29929f7656923abafa1d3a3af631d0))
* **upload:** keep backoff when `Retry-After` is `0` ([015c6d5](https://github.com/mdn/rucs/commit/015c6d514a72fe0a9480417d66aef1ac87f455c1))
* **upload:** send `Content-Length` for empty files ([0d3b34d](https://github.com/mdn/rucs/commit/0d3b34d9dab50a5f0ed98b9b4f065b0e5a3768d8))


### Miscellaneous

* **deps:** bump EmbarkStudios/cargo-deny-action from 2.1.1 to 2.1.2 ([#4](https://github.com/mdn/rucs/issues/4)) ([d48bdc4](https://github.com/mdn/rucs/commit/d48bdc4adee3a453d89718aeff08095cd60de4f3))
* **deps:** bump peter-evans/create-pull-request from 8.1.1 to 8.1.3 ([#3](https://github.com/mdn/rucs/issues/3)) ([887d606](https://github.com/mdn/rucs/commit/887d6066bfbfebeaedcecb5f5dfded86afb77f87))
* reset version to `0.0.0` ([a5a4c7f](https://github.com/mdn/rucs/commit/a5a4c7fb07bb4e03161b4774bf95298e266ec14b))
