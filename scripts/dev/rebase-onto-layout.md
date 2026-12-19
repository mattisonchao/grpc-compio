# Rebasing a branch onto the 0.1.1 layout

0.1.1 moved files, not behaviour: the crates went under `crates/`, the server's internals went from `transport/` to `server/`, every dependency is declared once in the root `Cargo.toml`, and grpc-compio's integration tests became one binary per area. Every public path still works. A branch started before 0.1.1 rebases in four steps.

## 1. Rebase with directory renames on

```sh
git fetch origin main
git -c merge.directoryRenames=true rebase --onto origin/main <old base>   # <old base>: where your branch left main
```

`-c` applies to this command only; it changes no git config. With it, git puts new files in a renamed directory at the new path (`grpc-compio/src/client/new.rs` lands in `crates/grpc-compio/src/client/new.rs`). Edits to moved files follow them.

Conflicts to expect, and how to resolve them:

| Conflict | Resolve |
|---|---|
| `routing/mod.rs`: your lines next to `pub(crate) mod redirect;` | Keep your lines; drop `redirect` (it lives in `server/` now). |
| A moved file's imports (`use super::group::...` against `use crate::routing::...`) | Keep the new-layout import, add yours in the same style. |
| A member `Cargo.toml`: your `foo = "1"` against `foo.workspace = true` | Keep `foo = { workspace = true, ... }`; add `foo` to `[workspace.dependencies]` in the root `Cargo.toml` (step 4). |

## 2. Run the check

```sh
scripts/dev/layout-check.sh --api
```

It lists what the rebase left in the old layout, one line each, and exits 1 until nothing is left. Fix each kind as below, then run it again.

## 3. Fix what rename detection can't

- **New directory at an old path** (`old path, move under crates/`): git only follows a directory rename into a directory that existed before. `git mv grpc-compio/proto crates/grpc-compio/proto`.
- **New crate at the root** (same message): `git mv grpc-compio-foo crates/grpc-compio-foo`, list it as `"crates/grpc-compio-foo"` in the workspace members, add `grpc-compio-foo = { version, path = "crates/grpc-compio-foo" }` to `[workspace.dependencies]` if another member uses it, and fix its `readme` and path dependencies.
- **New test file** (`test file at the top of tests/`, or `not declared in X/main.rs`): git puts new files from `tests/` into `tests/end2end_cpp/`, where most old files went. Move it to its area and declare it:

  | Area | What goes there |
  |---|---|
  | `api` | public types alone: codecs, metadata, status, placement, the runtime |
  | `client` | channels, balancing, resolvers, keep-alive |
  | `server` | handlers, trailers, serving per core, redirects, observers, interceptors |
  | `transport` | TCP, Unix, in-process, TLS (`#[cfg(feature = "tls")]`), compression, HTTP/3 (`#[cfg(feature = "http3")]`) |
  | `end2end_cpp` | gRPC C++'s end-to-end scenarios |

  ```sh
  git mv crates/grpc-compio/tests/end2end_cpp/tap.rs crates/grpc-compio/tests/server/tap.rs
  ```

  Then add `mod tap;` to `tests/server/main.rs`, and in the file replace `mod common;` with `use crate::common;` (`mod certs;` with `use crate::certs;`); drop it if the file doesn't use it. A test that sets process-wide state (a global allocator or tracing subscriber) stays a binary of its own at `tests/<name>.rs`, with `[[test]] required-features = ["client", "server"]` in `crates/grpc-compio/Cargo.toml`.
- **Old module path** (`crate::transport::stream`, `crate::transport::server::...`, `crate::routing::redirect`): rewrite to `crate::server::stream`, `crate::server::builder::...`, `crate::server::redirect`. The others (`driver`, `listener`, `shutdown`, `conn`, `owner`, `http2`, `unix`, `per_core`, `commands`) keep their names under `crate::server::`.
- **New file under `transport/`**: `transport/` holds only what clients and servers share (errors, TLS, I/O, the in-process pipe, HTTP/3's ALPN). Server-only code goes to `server/`; if it's public, re-export it from `transport/mod.rs` like `Server` and `Listener`.
- **Dependency not inherited**: move the version (and default features) to `[workspace.dependencies]` in the root `Cargo.toml`, and write `foo = { workspace = true, features = [...] }` in the member. A member that depends on `grpc-compio` or `grpc-compio-health` names its features (`features = ["default"]` for all of them); a workspace crate newly depended on gets a `{ version, path }` entry in the root.
- **Public item not named** (with `--api`): add it to `tests/api/public_api.rs`, under the features it needs, so a later move can't drop its path.

## 4. Check

```sh
scripts/dev/layout-check.sh --api
just check
```

Commit the fixes as one commit on top of the rebased branch ("build: <branch> on the 0.1.1 layout"), so every replayed commit stays as its author wrote it.

## Example

train-0.2 (13 commits, 41 files) rebased with two content conflicts (`routing/mod.rs`, `server/redirect.rs`) and one dependency conflict (`interop/compio/Cargo.toml`). The check then found: `grpc-compio/proto/` at the old path, the new `tap.rs` and `core_aware.rs` tests in `end2end_cpp/` (they belong in `server/` and `client/`), one `crate::transport::stream` import, and two public items the path test didn't name. One fixup commit, then `just check` passed.
