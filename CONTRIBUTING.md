# Contributing to grpc-compio

## Public API snapshots

Every published crate has a snapshot of its public API in `api/<crate>.txt`,
made with [cargo-public-api](https://github.com/cargo-public-api/cargo-public-api)
with all features on. The Public API workflow regenerates them on every pull
request and fails when they differ from the committed files, so every API
change shows up in the pull request's diff.

When you add, change or remove a public item, regenerate the snapshots and
commit them with the change:

```sh
# Once: the pinned tool and nightly (versions in the justfile: api_tool, api_nightly).
cargo install cargo-public-api --version 0.53.0 --locked
rustup toolchain install nightly-2026-12-01 --profile minimal

just api-snapshot   # rewrite api/*.txt
just api-check      # what CI runs: fails if api/ differs from what is committed
```

Review the `api/` diff like code: a removed or changed line is a breaking
change. The snapshots leave out blanket and auto-trait impls (`Send`, `Sync`,
...), which change with the nightly and would bury the real changes.

Bumping the nightly or the tool regenerates every snapshot; do it in a pull
request of its own, with no API change in it.
