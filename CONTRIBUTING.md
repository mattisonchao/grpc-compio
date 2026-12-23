# Contributing to grpc-compio

Thanks for helping. Issues and pull requests are welcome: bugs, gRPC features
other implementations have and grpc-compio lacks, docs and examples. For a
large change, open an issue first so we can agree on the shape.

The development rules (code, style, per-slot design, tests on both runtimes)
are in [AGENTS.md](AGENTS.md), for people and coding agents alike. User guides
and examples live in [skills/](skills/README.md). Security issues go through
the private flow in [SECURITY.md](SECURITY.md), never a public issue.

## Build and test

You need stable Rust (1.95 or newer; `rust-toolchain.toml` picks stable) and
[`just`](https://github.com/casey/just). Every task is a recipe; `just` lists
them. The main ones:

| Command | What it does |
|---|---|
| `just check` | What every change must pass: fmt, clippy, tests and docs on compio, the client-only and server-only builds, the workspace build and clippy on compio-sim, and the sim e2e scenarios |
| `just ci-lite` | Before every push: every configuration CI builds, compiled and linted with CI's flags, no tests (see [Before you push](#before-you-push)) |
| `just test [args]` | The tests on compio, all features |
| `just test-unit`, `just test-integration` | The two halves of `just test`: each crate's unit tests (white box), then the integration tests and doctests (black box); CI's Unit and Integration pipelines run them |
| `just sim-e2e [seeds]` | The sim e2e scenarios (`grpc-compio-sim-e2e`), the only tests that run on compio-sim (64 seeds by default, each run twice to check it replays) |
| `just sim-replay <seed> [filter]` | Replay one failing seed of the sim e2e scenarios exactly |
| `just sim-lint` | The whole workspace, all targets, built and linted with `--cfg compio_sim` |
| `just test-polling` | grpc-compio's tests on compio's polling driver alone (io_uring off) |
| `just features-check` | Build, lint and test with only the client, then only the server |
| `just interop` | The interop matrix against gRPC C++, grpc-go, tonic and grpc-rust |
| `just docs-rs` | Each published crate's docs as docs.rs builds them (the pinned nightly, every feature, `--cfg docsrs`) |
| `just file-size` | The file-size budget, without a build (see [File size](#file-size)) |
| `just coverage` | Line and region coverage on compio (see [Coverage](#coverage)) |
| `just e2e [filter]`, `just soak` | The multi-process end-to-end scenarios and the soak run (Linux) |
| `just examples` | Build every skill crate and run its examples |
| `just fuzz <target> [seconds]`, `just miri`, `just sanitize <address\|thread>` | Fuzzing, Miri and sanitizers, on the pinned nightly |
| `just grfc-watch` | New or changed gRFCs and gRPC releases since the compatibility table was last updated |

Use the recipes rather than raw cargo commands: the simulator needs both
`RUSTFLAGS` and `RUSTDOCFLAGS` set, which they do.

Unit tests (in the crate) and integration tests (real sockets) run on real
compio only. The simulator runs one crate: `grpc-compio-sim-e2e`
(`tests/sim-e2e`), black-box end-to-end scenarios that use the public API and
`rt::sim`, and check invariants (every call ends, histories are linearizable,
nothing leaks) under faults, partitions, restarts and virtual time. The rest
of the workspace only has to build with `--cfg compio_sim` (`just sim-lint`).
A failing scenario prints its seed; `just sim-replay <seed> <scenario>`
replays it exactly.

### Before you push

Run `just ci-lite` before every push. It builds and lints every configuration
CI builds, with CI's flags, but runs no tests, so it takes minutes: fmt and
the no-build checks, clippy with default features and with all of them, the
client-only and server-only builds, the whole workspace under
`--cfg compio_sim`, the docs, and the polling-driver test build. A change that
compiles in one configuration and not another fails here instead of in CI.

Then run the tests for what you touched (CI runs the full matrix on every
push):

- the tests of each crate you touched, on compio;
- `just sim-e2e` (64 seeds) if you touched transport, client or server
  behavior, or the sim layer;
- `just test-polling` (grpc-compio on compio's polling driver, io_uring off)
  if you touched tests, features or the runtime layer;
- `just deny` if you added or bumped a dependency.

### Running under compio-sim

The simulator is [compio-sim](https://github.com/mattisonchao/compio-sim),
enabled with `--cfg compio_sim` (the `sim-*` recipes set it and build into
`target/sim`). It runs each scenario on one thread with a seeded scheduler,
virtual time and simulated machines, so a seed reproduces a failure exactly.

```sh
just sim-e2e                           # 64 seeds per scenario, each run twice
just sim-replay 17 keepalive           # seed 17 of the scenarios matching "keepalive"
just sim-shard 0 2500 --release        # seeds 0..2500, as the nightly sweep does
just sim-stress                        # the streaming stress scenarios, 500 seeds in release
just sim-chaos                         # the chaos workloads (#50), 1024 seeds in release
```

The seeds of a scenario run in parallel, one per CPU (`COMPIO_SIM_JOBS=0`);
`COMPIO_SIM_JOBS=1` runs them one after another. Each seed is its own
simulation, so a failing seed replays the same either way.

- A scenario's body goes through `grpc_compio::rt::test`, and uses `rt::spawn`,
  `rt::sleep`, `rt::timeout` and `rt::now` rather than compio's or std's.
- Make sockets and files through compio or `rt`, never `std::net`, socket2
  or `std::fs`: on compio-sim those reach the real machine and fail the run.
- Don't port unit or integration tests to the simulator: a behavior that
  needs seeds, faults or virtual time gets a scenario in `tests/sim-e2e`.

[skills/testing](skills/testing/SKILL.md) has the details: the environment
variables, replaying a failure, and what compio-sim doesn't simulate yet.

The interop run needs Go, Docker (for gRPC C++), and cmake with a C++ compiler
(for grpc-rust); [interop/README.md](interop/README.md) says how to build the
peers and run single cases. Run it when you change anything on the wire.

## Checks beyond `just check`

`just check` is what every change must pass. CI also runs the checks below,
some on every pull request and some nightly or weekly. Each has a recipe, so
you can run it locally before CI does.

### File size

A Rust file stays within 500 lines (800 for a test file), and unit tests live
in their own file, not in an inline `mod tests { .. }`
([style/api.md](style/api.md#file-size)). Every file is within the budget, so
the check is strict: it is part of `just check` and `just ci-lite`, and CI
fails on it. The allowlist (`scripts/dev/file-size-allowlist.txt`) is empty
and only shrinks: split a file instead of listing it.

```sh
just file-size        # check the tree; no build
just file-size main   # also fail if the allowlist grew compared with main
```

### Coverage

The library crates target 100% line coverage and 97% region coverage,
measured with [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov) on
stable. Tests, benches, examples, skills, interop, generated `pb.rs` files and
build scripts don't count. Every crate meets the target, and CI holds it: the
coverage job of the Unit pipeline, run on every pull request and push, fails
below the target, and `unit-result` needs it.

```sh
cargo install cargo-llvm-cov --locked
rustup component add llvm-tools-preview

just coverage       # the tests on compio, all features; fails below the target
```

`just coverage` writes a per-crate report to `target/coverage/report.txt` and
the line-by-line `lcov.info` next to it, for any lcov viewer. CI runs the tests twice
(`COVERAGE_RUNS=2 just coverage`) and counts a line that either run covers, so
a timing-dependent line one run misses doesn't fail the gate; locally it runs
once. Coverage is
measured on real compio only: the simulator runs only the sim e2e scenarios.
The checker is a Python script (`scripts/find-python.sh` finds `python3`;
`just coverage-check-test` runs its tests, as `just ci-lite` does).

Regions are counted once per source region: a region is covered when any
instantiation of its function covers it. llvm-cov's own summary counts every
instantiation apart: a generic or async function once per instantiation,
and every function twice, once in the unit-test build and once in the
library build the integration tests link. So a region a unit test covers
would still count as missed in the other build. Lines already merge this
way (lcov counts a line covered if any instantiation runs it). The report
prints the raw per-instantiation count beside the gated one, for
information.

Code that no test can reach gets a marker with its reason:

```rust
// coverage: unreachable (the length was checked above)
// coverage: platform (macOS only)
```

A marker at the end of a line of code excludes that line. A marker on a line
of its own excludes the next line of code. Either way, when that line opens a
block or a multi-line expression, the whole block is excluded. The kinds are
`unreachable` and `platform`, and every marker needs its `(reason)`. A marker
that no longer excludes an uncovered line is reported as stale; remove it.

For whole files, or code you can't mark, add an entry to
`coverage-allowlist.toml`:

```toml
[[exclude]]
path = "crates/<crate>/src/<file>.rs"   # a glob, relative to the repo root
reason = "why no test can reach it"
lines = [10, 40]                        # optional, inclusive; the whole file without it
```

Every entry needs a reason, and an entry that matches no file is an error.
Entries are reviewed like code: "no test yet" is not a reason.

### Fuzzing

`fuzz/` is a separate [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz)
workspace on the pinned nightly (`nightly_toolchain` in the justfile, found
with or without rustup). Its targets cover the parsers that read input from
peers and from configuration: framing, metadata, service config,
authorization policies, xDS resources, HTTP/3 connection IDs and connect
steering. CI fuzzes every target nightly, with a cached corpus.

```sh
cargo install cargo-fuzz --locked
just fuzz-list          # the targets
just fuzz framing 300   # fuzz one target for 300 seconds (default 60)
just fuzz-seeds         # add what the unit tests parse to the corpora
just fuzz-cmin framing   # shrink a corpus to the inputs that each reach new code
```

A crash is saved in `fuzz/artifacts/<target>/`. When you fix it, add the
input as a regular test.

### Miri and sanitizers

CI runs these nightly, on the pinned nightly:

```sh
just miri               # Miri over the tests of the code that uses unsafe (metadata, codec buffers)
just sanitize address   # the test suite under AddressSanitizer
just sanitize thread    # under ThreadSanitizer (rebuilds std; x86_64, or aarch64 with a 39-, 42- or 48-bit address space)
```

The `miri` recipe's comment in the justfile says what Miri can't run (code
that makes syscalls, and anything on the compio runtime). New `unsafe` code
needs tests that Miri can run.

### End-to-end tests and soak

`tests/e2e` (crate grpc-compio-e2e, not published) runs real server, client
and control-plane processes over real sockets: every slot, TLS, HTTP/3, slot
routing, steering, graceful shutdown and xDS. Linux only; `just test` runs
them too.

```sh
just e2e              # every scenario
just e2e <filter>     # the scenarios whose names match
just soak             # mixed traffic, then fails on failed calls, leaks or p99 growth
```

The soak run writes its report to `soak-out/`. The nightly job runs it for 3
hours (`just soak --duration-secs 10800 --interval-secs 30`); its thresholds
and why they are set where they are are in `tests/e2e/src/soak.rs`.

### Examples

`just examples` (`scripts/examples.sh`) builds every skill crate
(`skills/*/Cargo.toml`) and runs its examples the way their docs say,
checking what they print. CI runs it on pull requests and on pushes to `main`. A new skill
binary needs a row in the script's table, or the run fails.

### Interop

`just interop` runs the interop matrix (see [Build and test](#build-and-test)).
CI runs it every night and on pushes to `main` that touch `interop/`,
`scripts/interop/` or the workflow. A failed run comments on the open
`interop-failing` issue, or opens one. Run it yourself when you change
anything on the wire.

### gRFC tracking

[The compatibility table](skills/reference/compatibility.md#grfcs) lists
every gRFC and where grpc-compio stands on it. A weekly job keeps it current:
every Monday it lists new, changed or removed gRFCs, and new gRPC C++, Go,
Java and tonic releases, since `scripts/grfc-watch/baseline.txt`. It keeps
one open issue labelled `grfc-watch` with a checklist: update the table, open
issues for new gaps, move the baseline, then close the issue. No API token is
needed.

```sh
just grfc-watch          # what changed since the baseline, as Markdown; nothing printed means nothing changed
just grfc-watch update   # move the baseline
```

Commit the new baseline together with the rows it changes in
compatibility.md.

## Pull requests

Changes land through a pull request against `main` (or a `release/X.Y`
branch, for a fix to a released line). Branch protection turns on after
0.13.0 ships; from then on nothing is pushed to those branches directly.
Until then maintainers may still push to `main`, and CI runs the same
pipelines on those pushes.

1. Fork the repository (or branch, if you have write access) and make your
   change on a branch.
2. Run `just ci-lite`, then the tests for what you touched ([Before you
   push](#before-you-push)); `just check` runs everything. If you changed the
   public API, update the snapshots (see below).
3. Open a pull request and fill in the template's checklist. Fix failures by
   pushing to the same branch; a new push cancels the run in progress.
4. Once the required checks pass and the change is reviewed, it is merged by
   rebase (with auto-merge, `gh pr merge --auto --rebase`).

CI runs three pipelines, each with one required check:

| Required check | Pipeline | What must pass |
|---|---|---|
| `lint-result` | CI – Lint (`ci.yml`) | fmt and the no-build checks, every commit signed off, clippy, docs, the client-only and server-only builds, both MSRVs, the public API snapshots, semver, cargo-deny, the docs.rs build |
| `unit-result` | CI – Unit (`unit.yml`) | each crate's unit tests, on the io_uring and polling drivers, and the coverage target |
| `integration-result` | CI – Integration (`integration.yml`) | the integration tests and doctests, the default-features suite, the sim e2e scenarios (64 seeds, each replayed), the examples |

A pull request that changes only documentation (`*.md`, `assets/`,
`LICENSE`) skips the code jobs; the checks still report. Pull requests run
on Linux x86_64; pushes to `main` and `release/*` add arm64. Two
workflows are not required: **CI – macOS** (on pushes, nightly, and on a
pull request with the `ci:macos` label; add it when you touch platform
code) and **CI – Benchmark** (on pushes, and on a pull request with the
`benchmark` label; add it to a performance change). The nightly workflows
(the deep sim sweep, fuzzing, sanitizers, soak, interop, benchmarks) report
on the Actions tab and open an issue when they fail.
[RELEASING.md](RELEASING.md#what-ci-checks) has the full list.

Keep a pull request to one topic: a fix, a feature, a refactor. Several small
pull requests are easier to review than one large one.

## Commits

- Small commits, one logical change each. The message starts with the area
  (`client: ...`, `server: ...`, `xds: ...`, `docs: ...`, `ci: ...`) and says
  what changed; the body says why.
- Sign off every commit (`git commit -s`), certifying the
  [Developer Certificate of Origin](https://developercertificate.org/). CI's
  sign-off check fails a pull request with an unsigned commit; fix it with
  `git rebase --signoff origin/main` and push again.
- All code is your own: don't copy code, comments or tests from other gRPC
  implementations. Specs, gRFCs and observed behaviour are fine (AGENTS.md has
  the details).
- Main always builds and passes every check.

## Release notes

[CHANGELOG.md](CHANGELOG.md) has an entry per release, and the release
workflow uses it as the body of the release on
[GitHub Releases](https://github.com/mattisonchao/grpc-compio/releases).
`just release-notes <milestone>` drafts the entry from the milestone's closed
issues and the commits since the last tag, grouped by label (breaking, bug,
enhancement, documentation, testing, dependencies), with one GitHub API call
per 100 issues. Rerun it as issues close: it rewrites only the lines between
the GENERATED markers and keeps the hand-written **Highlights** and
**Upgrading** sections. To move an issue to another section or reword its
line, add `<!-- override #N [Section]: text -->` to the entry. So label each issue, and end each commit message with
`Fixes #N` or `Refs #N`. A change that breaks anything also says what
users should do, for the release's **Upgrading** section. [STABILITY.md](STABILITY.md) says what a release may break.

A release that starts a new minor line also updates the supported-versions
table in [SECURITY.md](SECURITY.md), in the release pull request
(`just release-prep` does it). [RELEASING.md](RELEASING.md) has the steps of
a release.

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

The recipes find the nightly through rustup, or straight from
`$RUSTUP_HOME/toolchains` (default `~/.rustup`) when there is no rustup proxy.
A failed run leaves `api/` as it was.

Review the `api/` diff like code: a removed or changed line is a breaking
change. The snapshots leave out blanket and auto-trait impls (`Send`, `Sync`,
...), which change with the nightly and would bury the real changes.

Bumping the nightly or the tool regenerates every snapshot (and moves the
docs.rs build, `just docs-rs`, to that nightly); do it in a pull request of
its own, with no API change in it.

## Semver checks

The semver job runs [cargo-semver-checks](https://github.com/obi1kenobi/cargo-semver-checks)
on every pull request and push: it compares each published crate with the
previous release (the newest `v*` tag below the workspace version) and fails when the change needs a
bigger version bump than the workspace version says. A patch version (0.8.0 →
0.8.1) may not change the API; the next minor (0.8 → 0.9) may break it. So
`main` moves to the next minor version right after a release, and a
`release/0.x` branch keeps the patch version.

```sh
cargo install cargo-semver-checks --version 0.52.0 --locked
just semver-check          # against the newest release tag
just semver-check v0.8.0   # against a given tag
```

`just release-check` runs it too.

A patch release that must break the API on purpose (decided, and written in
its CHANGELOG's Upgrading section) lists each break in
`scripts/release/semver-exceptions.txt`: the baseline tag, the crate, the
lint and the item path, as cargo-semver-checks prints them. The check then
passes against that baseline only when every failure it reports is listed;
any other failure still fails it, and the entries no longer apply once the
next release is the baseline.

## Dependencies

`deny.toml` is the dependency policy, checked with
[cargo-deny](https://github.com/EmbarkStudios/cargo-deny) and
[cargo-audit](https://github.com/rustsec/rustsec/tree/main/cargo-audit):
permissive licenses only, no OpenSSL, no new duplicate versions, crates.io
only, and no crate with a RustSec advisory. Every exception in it says why;
add one only with a reason, and drop it once it no longer applies.

```sh
cargo install cargo-deny --version 0.22.3 --locked
cargo install cargo-audit --version 0.23.0 --locked
just deny         # licenses, bans, duplicates, sources: the deny job in CI
just advisories   # RustSec advisories: the daily Advisories workflow
```

The Advisories workflow also runs on pull requests that change a
`Cargo.toml`, `Cargo.lock` or `deny.toml`.
