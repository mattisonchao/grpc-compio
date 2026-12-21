# API conventions

How grpc-compio's public API is shaped. New code follows these rules, and 0.8 brings the existing API in line. They build on [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html) and the [Rust API guidelines](https://rust-lang.github.io/api-guidelines/naming.html). Where tonic names the same concept, we use tonic's name.

## Module files

`lib.rs` and every `mod.rs` hold declarations only:
- the module's doc comment;
- `mod` declarations and `pub use` re-exports;
- public trait definitions;
- type aliases.

They contain no implementation: no `impl` blocks, no functions, no structs or enums with behavior, no statics or constants with logic. A type and its `impl` live in a file named after the module or the type (`client/endpoint.rs`, `server/router.rs`), and a trait's provided methods stay short.

The point: anyone opening a module file sees its API surface at a glance, and implementation changes never touch the files that define the API.

## File size

A Rust file stays within 500 lines, or 800 for a test file (one under a `tests/` directory or named `tests.rs`). Unit tests live in their own file (`#[cfg(test)] mod tests;`), not in an inline `mod tests { .. }`. `just file-size` checks both, without a build.

A split must keep every file reachable: a `.rs` file that no `mod` declaration, `#[path]` or `include!` reaches neither compiles nor runs, and `just module-files` fails on it.

Files over the budget today are listed in `scripts/dev/file-size-allowlist.txt` with their size as a ceiling. The list only shrinks: a listed file may not grow past its ceiling, and an entry goes once its file is back within budget. Until the existing big files are split (0.9, #29), the CI job reports problems without failing; after that it is strict and joins `just check`.

## Getters

| Kind | Shape | Example |
|---|---|---|
| Read a field | `foo(&self) -> &T`, or `-> T` if `T: Copy` | `endpoint.uri()`, `status.code()` |
| Mutable access | `foo_mut(&mut self) -> &mut T` | `request.metadata_mut()` |
| Boolean | `is_foo()` / `has_foo()`, named for the positive case | `is_ready()`, never `is_no_compression()` |
| Optional | `foo(&self) -> Option<&T>`; never panic for a missing value | `server.local_addr() -> Option<SocketAddr>` |

- **No `get_` prefix.** The only exceptions are tonic's `get_ref`/`get_mut` on `Request`, `Response` and `Streaming`, and tonic's Endpoint `get_*` getters, which can't share a name with the builder setters; both kept so tonic code ports unchanged.
- **A getter never panics.** If the value can be missing, return `Option`; if reading can fail, return `Result`.

## Setters

| Kind | Shape | Example |
|---|---|---|
| On a value | `set_foo(&mut self, value)` | `request.set_timeout(d)` |
| Take out a value | `take_foo(&mut self) -> Option<T>` | `response.take_trailers()` |
| On a builder | `foo(self, value) -> Self`, with no `set_`/`with_` prefix | `Server::builder().max_connections(100)` |
| Copy with a change | `with_foo(self, value) -> Self`, on value types that aren't builders | `Status::with_details(..)` |
| Per-core factory | `foo_with(self, f: F) -> Self`, where `f` runs once per core | `connector_with(|| ..)` |

- **Builders** are `Server`, `Router`, `Endpoint`, and the `*Config`/options types. Their setters consume and return `Self`, so they chain.
- **Argument types are the same everywhere:**
  - an optional setting takes `impl Into<Option<T>>`, where `None` means off or the default;
  - durations are `Duration`;
  - on/off is a `bool` argument (`tcp_nodelay(true)`), not a no-argument "enable" method. If the meaning of a `bool` isn't obvious, use an enum.
- **A setting that exists on both client and server** has the same name and argument type on both, e.g. `http2_max_header_list_size`.
- **Use tonic's name** when tonic has the setting, e.g. `http2_keepalive_interval`, `tcp_keepalive`, `concurrency_limit_per_connection`.

## Constructors and conversions

- **Constructors:** `new` is the main one; `try_new` when it can fail; `from_*` builds from another form (`from_static`, `from_std`); `builder()` returns a builder.
- **Conversions:** `as_*` is a cheap borrow, `to_*` an expensive or owned copy, `into_*` consumes. Implement `From`/`TryFrom`/`FromStr` instead of look-alike methods.

## Fields

- **Private fields with accessors** are the default.
- **Public fields** only on passive records: resolver updates, channelz info snapshots, per-call config. Those are `#[non_exhaustive]` so they can grow.
- **No public tuple fields** (`Foo(pub T)`) on types that may grow; give the value an accessor.

## Errors

- Each module's errors are a `thiserror` enum named `*Error`, marked `#[non_exhaustive]` and `#[must_use]`.
- A call's outcome is a `Status`. Configuration and setup mistakes return the module's error type, never a panic.
