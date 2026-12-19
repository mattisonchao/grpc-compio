# Development rules

Rules for everyone working on grpc-compio, people and coding agents alike.

## Build and test

Every change passes all of these before it lands:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo doc --workspace --no-deps --all-features

# The same suite on the deterministic simulator. Both flags are needed:
# without RUSTDOCFLAGS the doctests silently fail to build.
export RUSTFLAGS="--cfg grpc_compio_sim" RUSTDOCFLAGS="--cfg grpc_compio_sim"
CARGO_TARGET_DIR=target/sim cargo clippy --workspace --all-targets -- -D warnings
CARGO_TARGET_DIR=target/sim cargo test --workspace
```

- A failing simulator test prints its seed; `GRPC_COMPIO_SIM_SEED=<seed>` replays it exactly, and `GRPC_COMPIO_SIM_SEEDS=<n>` runs more seeds.
- Interop with gRPC C++, grpc-go, tonic and grpc-rust: `scripts/interop/validate.sh` (see the interop docs).
- Benchmarks: `benches/run.sh`. Performance changes report numbers before and after.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other gRPC implementations or other projects. Specifications (gRFCs, the gRPC HTTP/2 protocol, proto files) and observed behaviour are fine. No third-party license headers.
- **Every feature is tested on both runtimes:** compio with real sockets, and the deterministic simulator through `grpc_compio::rt::test`.
- **Per-core, `!Send`.** Per-core types don't take `Send` bounds. Nothing on the request path takes a lock or crosses threads; cores talk only through their inboxes.
- **One owner per piece of state.** Connection, channel and core state is owned by a sans-IO state machine (events and the current time in, actions out, `poll_timeout` for its next deadline), run by a thin driver task. Other tasks send it commands on a core-local queue or read a snapshot it publishes. No `Rc<RefCell<..>>` shared between tasks, and never hold a `RefCell` borrow across an `.await`.
- **The data path is direct:** handler, codec, HTTP/2 stream, with no extra queue in front of HTTP/2 flow control.
- **Errors** use `thiserror`.
- **Dependencies** are declared once in the root `Cargo.toml` under `[workspace.dependencies]`; crates inherit them with `{ workspace = true }`.
- **Optional pieces stay optional.** TLS, compression and HTTP/3 are cargo features, off by default.

## Commits

- Small commits, one logical change each, with a message that says what changed (`client: ...`, `server: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
- Main always builds and passes every check above.

## Docs

- User-facing documentation lives in `docs/`; prefer a small diagram (Mermaid) over long prose.
- The README stays short: why, compatibility, features, install, contributing, license.
- There is no changelog file; release notes are generated on GitHub Releases from the commits.

## Releases

Versions ship in order (0.1, 0.2, ...). A version ships only when every feature planned for it is implemented and tested; a release is never just a version bump. Pushing a `v*` tag publishes the crates and creates the GitHub release.
