# Development rules

Rules for everyone working on grpc-compio, people and coding agents alike.

## Build and test

All tasks run through [`just`](https://github.com/casey/just); `just` lists them.

| Command | What it does |
|---|---|
| `just check` | Everything a change must pass before it lands: fmt, clippy, tests and docs on compio, the workspace build and clippy on compio-sim (the simulator), and the sim e2e scenarios |
| `just test` | Unit and integration tests, on real compio |
| `just test-unit`, `just test-integration` | The two halves of `just test`: unit tests (white box), then integration tests and doctests (black box), as CI's Unit and Integration pipelines run them |
| `just sim-e2e [seeds]` | The sim e2e scenarios (`grpc-compio-sim-e2e`, the only tests that run on compio-sim): 64 seeds by default, each run twice to check it replays |
| `just sim-replay <seed> [filter]` | Replay one failing seed of the sim e2e scenarios exactly |
| `just sim-shard <first> <seeds> [args]` | Seeds `first..first+seeds` of the sim e2e scenarios, each run twice (`COMPIO_SIM_CHECK_DETERMINISM=0`: once); the nightly deep sweep, sharded (add `--release` for many seeds) |
| `just test-polling` | grpc-compio on compio's polling driver alone (io_uring off) |
| `just lint`, `just sim-lint`, `just doc`, `just fmt` | The individual checks (`sim-lint`: the whole workspace, all targets, built and linted with `--cfg compio_sim`) |
| `just interop` | The interop matrix against gRPC C++, grpc-go, tonic and grpc-rust |
| `just bench` | Benchmarks against tonic; performance changes report numbers before and after (`just bench-regress` compares two builds) |
| `just style` | Style-guide findings (report-only for now; see [Style](#style)) |
| `just module-files` | Checks that `lib.rs` and `mod.rs` files hold declarations only, and that a `mod` declaration reaches every `.rs` file, so none silently stops compiling (part of `just check`; see [Style](#style)) |
| `just release-check` | A release, locally: the full check, interop and packaging. CI runs the sim e2e scenarios on every push and their deep seed sweep nightly, and a release publishes only a commit whose CI passed |

Use the recipes rather than raw cargo commands: the simulator needs `RUSTFLAGS` and `RUSTDOCFLAGS` set to `--cfg compio_sim`, which the recipes do. Under that cfg the manifests take compio from the `compio-dst` crates (compio with the hooks compio-sim needs) instead of `compio`; the code is the same.

### Running under compio-sim

- **Only the sim e2e scenarios run on compio-sim.** Unit tests (in the crate) and integration tests (real sockets) run on real compio only; under `--cfg compio_sim` they only have to build (`just sim-lint`). A behavior that needs seeds, faults or virtual time gets a black-box scenario in `tests/sim-e2e` (`grpc-compio-sim-e2e`: the public API and `rt::sim` only), with invariant expectations; don't port other tests to the simulator.
- **A scenario's body goes through `grpc_compio::rt::test`**, which runs it once per seed on compio-sim. Library code reaches the runtime only through `grpc_compio::rt` (spawn, timers, the clock, sockets, `random_u64`, `on_the_real_disk`); its module docs say what each item does and which are settled. `rt` is `#[doc(hidden)]` and not a stable API.
- **A failure prints its seed.** `just sim-replay <seed> <test>` reruns exactly that run. A replay mismatch (`COMPIO_SIM_CHECK_DETERMINISM`, which `sim-e2e` and `sim-shard` set) means something outside the seed decided the run: an escape to the real OS, a thread, or the wall clock.
- **No escapes:** sockets and files through compio or `rt` (`std::net`, socket2 and `std::fs` reach the real machine and fail the run), host files through `rt::on_the_real_disk`, threads through `compio_sim::outside_simulation` or simulated cores (`Slots` starts its slots on them).
- **What compio-sim doesn't simulate yet** (threads, sockets made outside compio, kernel steering) is listed in [skills/testing](skills/testing/SKILL.md#known-gaps); a scenario stays clear of it.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other gRPC implementations or other projects. Specifications (gRFCs, the gRPC HTTP/2 protocol, proto files) and observed behaviour are fine. No third-party license headers.
- **Every feature is tested on real compio** (unit and integration tests); behavior under faults, partitions, restarts and virtual time is covered by the sim e2e scenarios.
- **Per-slot, `!Send`.** Per-slot types don't take `Send` bounds. Nothing on the request path takes a lock or crosses threads; slots talk only through their inboxes.
- **One owner per piece of state.** Connection, channel and slot state is owned by a sans-IO state machine (events and the current time in, actions out, `poll_timeout` for its next deadline), run by a thin driver task. Other tasks send it commands on a slot-local queue or read a snapshot it publishes. No `Rc<RefCell<..>>` shared between tasks, and never hold a `RefCell` borrow across an `.await`.
- **The data path is direct:** handler, codec, HTTP/2 stream, with no extra queue in front of HTTP/2 flow control.
- **Errors** use `thiserror`.
- **Dependencies** are declared once in the root `Cargo.toml` under `[workspace.dependencies]`; crates inherit them with `{ workspace = true }`.
- **Optional pieces stay optional.** TLS, compression and HTTP/3 are cargo features, off by default.

## Style

We follow [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html), on top of rustfmt and clippy. `just style` reports what tools can check; it is report-only until the existing code is cleaned up, after which it joins `just check`. New code follows the guide now.

In short:
- **Imports:** one module per `use` line (no `::` inside `{}`); no glob imports, except `use super::*` in test modules and `use Enum::*` inside a function about that enum. Import traits in the function that uses them.
- **Unsafe:** only where there is no safe way, inside a safe abstraction, with a `# Safety` doc section and a `// SAFETY:` comment on every `unsafe` block and impl.
- **Panics:** a panic is a bug. Outside tests, use `expect("why it can't fail")`, not `unwrap()`; document `# Panics`; give `assert!` a message that says more than the condition. Never `catch_unwind`.
- **APIs:** borrow (`&str`, `&[T]`, `Option<&T>`), don't clone to dodge the borrow checker; return iterators rather than `Vec` in library code; an `enum` instead of a `bool` parameter whose meaning isn't obvious; implement standard traits (`FromStr`, `Default`, `From`) instead of look-alike methods; `#[must_use]` on error types and on functions whose result must be used; `#[non_exhaustive]` on public enums and option structs that may grow.
- **Names:** `new`, `try_new`, `from_*` constructors; `foo`/`foo_mut`/`set_foo`/`take_foo`/`with_foo` accessors; extension traits end in `Ext`; no abbreviations a newcomer wouldn't know. The full getter, setter, builder and field rules are in [style/api.md](style/api.md).
- **Module files:** `lib.rs` and `mod.rs` hold declarations only: docs, `mod` and `pub use` lines, public trait definitions and type aliases. No `impl` blocks, functions or types with behavior; those live in files named after the module or type ([style/api.md](style/api.md#module-files)).
- **Code:** write out the type for `.into()`, `.parse()` and long iterator chains; prefer `if let`/`let else` over check-then-unwrap; no `Iterator::for_each`; macros only when a function can't do it.

Exceptions for grpc-compio, where its model needs them:
- **`Rc` and `RefCell` are the norm for per-slot state** (the guide says avoid them). Each slot owns its state and shares it with its own tasks only, which is what keeps atomics and locks off the request path. `Arc` is for what crosses slots.
- **Locks and atomics** appear only where state crosses slots (snapshots, slot inboxes, registries read by admin services), each with an `#[allow]` and a comment saying why.
- **Time and sleeping go through `rt`**, never `std::time::Instant::now` or `std::thread::sleep`, so the simulator can control them. `rt` itself, and code that measures the real world (benchmarks), are the exceptions.
- **`catch_unwind`** is used once: the simulator's runner catches a failing seed's panic to report the seed.
- **Cargo's layout** (`src/`, `tests/`), not the guide's flat Chromium layout.
- **Tests use `#[test]` and `grpc_compio::rt::test`**, not a codebase-specific framework.

Our own rules, on top of the guide, are in [Code](#code): per-slot `!Send` types, one owner per piece of state as a sans-IO state machine, a direct data path, and every feature tested on both runtimes.

## Commits

- Small commits, one logical change each, with a message that says what changed (`client: ...`, `server: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
- Main always builds and passes every check above.

## Docs

- User-facing documentation and examples live in `skills/`: one folder per topic with a `SKILL.md` (frontmatter `name` and `description`, then a short guide) and its example code. Prefer a small diagram (Mermaid) over long prose.
- The README stays short: why, compatibility, features, install, contributing, license.
- [CHANGELOG.md](CHANGELOG.md) has an entry per release (since 0.8.0), drafted by `just release-notes <milestone>` with hand-written Highlights and Upgrading sections; the release workflow uses it as the release page on GitHub Releases. A change that breaks anything adds its line to the next entry's Upgrading section.

## Releases

Versions ship in order (0.1, 0.2, ...). A version ships only when every feature planned for it is implemented and tested; a release is never just a version bump. Pushing a `v*` tag publishes the crates and creates the GitHub release. From 0.13.1 on, a release is a pull request made by `just release-prep`, then a tag pushed by `just release-tag`: [RELEASING.md](RELEASING.md) has the steps, the branches and the CI pipelines.
