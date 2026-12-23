# Build, test and release tasks for grpc-compio. Run `just` to list them.
# CI runs these same recipes.

set shell := ["bash", "-euo", "pipefail", "-c"]

# Simulated runs: compio-sim simulates compio itself, with a seeded
# scheduler, virtual time, and simulated machines, networks and disks. Under
# `--cfg compio_sim`, compio is the compio-dst crates: the same release with
# the hooks compio-sim needs.
sim_flags := "--cfg compio_sim"
# The workspace-wide sim build and lint (`just sim-lint`) turn on every
# optional feature; the sim e2e crate turns on what its scenarios need itself.
sim_features := "grpc-compio/tls,grpc-compio/tls-webpki-roots,grpc-compio/gzip,grpc-compio/deflate,grpc-compio/zstd,grpc-compio/http3,grpc-compio/dns-records,grpc-compio/http1"

# The cargo profile of the compio-sim test runs (Cargo.toml: opt-level 1, debug
# assertions on). Left out when the arguments pick a profile themselves, as the
# nightly workflow does with --release.
sim_profile := "sim"

# The black-box end-to-end scenarios (tests/sim-e2e, #159): the only tests that
# run on compio-sim. Unit and integration tests run on real compio only.
sim_e2e := "grpc-compio-sim-e2e"
# `sim-e2e`, `sim-shard`, `sim-stress` and `sim-chaos` run a test's seeds in
# parallel, one per CPU (COMPIO_SIM_JOBS, default 0 here; COMPIO_SIM_JOBS=1
# runs them in order).
# Each seed is still its own simulation, so a seed replays the same either way.

# The crates published to crates.io, in dependency order.
published := "grpc-compio-build grpc-compio grpc-compio-types grpc-compio-alts grpc-compio-health grpc-compio-reflection grpc-compio-channelz grpc-compio-orca grpc-compio-logging grpc-compio-otel grpc-compio-fault grpc-compio-rls grpc-compio-google grpc-compio-xds grpc-compio-grpclb grpc-compio-web"

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    scripts/dev/with-toolchain.sh stable cargo fmt --all

# Check formatting without changing files. Both fmt recipes use the stable
# toolchain's rustfmt (rust-toolchain.toml), as CI does, even where another
# rustfmt comes first on PATH: rustfmt versions differ in small ways, such as
# trailing blank lines (scripts/dev/with-toolchain.sh finds it).
fmt-check:
    scripts/dev/with-toolchain.sh stable cargo fmt --all --check

# Build everything.
build:
    cargo build --workspace --all-targets $(scripts/dev/features.sh)

# Type-check everything with the default features (the msrv job does it per
# Rust version: `msrv-check` and `msrv-check-1-99`).
check-default:
    cargo check --workspace --all-targets

# `cargo check` under compio-sim; the msrv job runs it too.
sim-check-default:
    RUSTFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        cargo check --workspace --all-targets --features {{sim_features}}

# The crates that need Rust 1.99: grpc-compio-otel (nanometer needs it) and
# the unpublished crates that use it. The rest of the workspace builds on
# 1.95, the workspace's rust-version; the msrv job checks each set on its own
# version, so neither forces the other's.
msrv_1_99 := "grpc-compio-otel grpc-compio-interop grpc-compio-sim-e2e"

# `check-default` and `sim-check-default` without the crates of `msrv_1_99`:
# what the msrv job runs on 1.95.
msrv-check:
    cargo check --workspace --all-targets $(printf -- '--exclude %s ' {{msrv_1_99}})
    RUSTFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        cargo check --workspace --all-targets --features {{sim_features}} $(printf -- '--exclude %s ' {{msrv_1_99}})

# The same for the crates of `msrv_1_99` alone: what the msrv job runs on 1.99.
msrv-check-1-99:
    cargo check --all-targets $(printf -- '-p %s ' {{msrv_1_99}})
    RUSTFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        cargo check --all-targets --features {{sim_features}} $(printf -- '-p %s ' {{msrv_1_99}})

# grpc-compio-otel's histogram tests and `HistogramCollector`, in their own
# workspace with the patched OpenTelemetry SDK (tests/otel-histograms): lint,
# then test. CI's otel-histograms job runs it on 1.99.
otel-histograms *args:
    cargo clippy --manifest-path tests/otel-histograms/Cargo.toml --all-targets -- -D warnings
    cargo test --manifest-path tests/otel-histograms/Cargo.toml {{args}}

# The public API of grpc-compio-otel with its `prometheus` feature
# (HistogramCollector), which api/grpc-compio-otel.txt can't show: built in
# tests/otel-histograms, against the patched SDK, into
# api/grpc-compio-otel-prometheus.txt. Needs what `api-snapshot` needs.
otel-histograms-api:
    scripts/dev/with-toolchain.sh "{{api_nightly}}" cargo public-api --manifest-path tests/otel-histograms/Cargo.toml \
        -p grpc-compio-otel \
        -ss --color never > api/grpc-compio-otel-prometheus.txt

# Fail when that API differs from its snapshot.
otel-histograms-api-check: otel-histograms-api
    @git diff --exit-code -- api/grpc-compio-otel-prometheus.txt \
        || { echo "the API of grpc-compio-otel with its prometheus feature changed: run just otel-histograms-api and commit it."; exit 1; }

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets $(scripts/dev/features.sh) -- -D warnings

# Report style-guide findings (Google's Rust style guide plus our per-slot rules;
# see AGENTS.md). Report-only for now: it never fails, and `just check` doesn't run it.
style:
    -CLIPPY_CONF_DIR=style cargo clippy --workspace --all-targets $(scripts/dev/features.sh) -- \
        -W clippy::undocumented_unsafe_blocks -W clippy::wildcard_imports \
        -W clippy::unwrap_used -W clippy::exhaustive_enums -W clippy::needless_for_each \
        -W clippy::disallowed_methods -W clippy::disallowed_types
    -@if rustup toolchain list 2>/dev/null | grep -q nightly; then \
        cargo +nightly fmt --all --check -- --config-path style/rustfmt.toml; \
    else echo "style: install a nightly toolchain to check the nightly-only rustfmt options"; fi

# Check that lib.rs and mod.rs hold declarations only (style/api.md), and that
# a `mod` declaration, `#[path]` or `include!` reaches every .rs file, so none
# silently stops compiling (and its tests running); no build.
module-files:
    scripts/dev/module-files.sh
    scripts/dev/orphan-modules.sh

# Check the repository layout (#221): crates under crates/, integration tests
# one binary per area, every dependency inherited from the workspace; no build.
layout-check:
    scripts/dev/layout-check.sh

# Check the file-size budget (style/api.md, "File size"): 500 lines per Rust
# file, 800 per test file, no inline test modules, with a shrink-only
# allowlist. With `base` (a revision), the allowlist also may not grow
# compared with the base. No build. Part of `check` and `ci-lite` since every
# file is within budget (#193): the allowlist is empty.
file-size base="":
    scripts/dev/file-size.sh {{base}}

# Lint with the default features only.
lint-default:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests on compio.
test *args:
    cargo test --workspace $(scripts/dev/features.sh) {{args}}

# CI's Unit pipeline: each crate's unit tests (its lib and bin test targets,
# which see the crate's internals), the white-box half of `just test`.
test-unit *args:
    cargo test --workspace $(scripts/dev/features.sh) --lib --bins {{args}}

# CI's Integration pipeline: the integration test binaries (tests/, the
# public API only) and the doctests, the black-box half of `just test`. (With
# the default features cargo can't select this half alone: `--test '*'`
# fails on test binaries whose required features are off. CI runs
# `test-default` whole there.) Black-box tests on real compio, every feature.
test-integration *args:
    cargo test --workspace $(scripts/dev/features.sh) --test '*' {{args}}
    cargo test --workspace $(scripts/dev/features.sh) --doc {{args}}

# Black-box tests on compio's polling driver alone, as `test-polling`.
test-integration-polling *args:
    cargo test -p grpc-compio --no-default-features --features {{polling_features}} --test '*' {{args}}
    cargo test -p grpc-compio --no-default-features --features {{polling_features}} --doc {{args}}

# Run the tests on compio with the default features only.
test-default *args:
    cargo test --workspace {{args}}

# The features of the polling-driver runs: no io_uring, no `tls`.
polling_features := "client,server,prost,polling,http1"

# Run grpc-compio's tests on compio's polling driver alone, HTTP/1.1 included; `just test-polling
# --no-run` only builds them (as `ci-lite` does).
test-polling *args:
    cargo test -p grpc-compio --no-default-features --features {{polling_features}} {{args}}

# The multi-process end-to-end scenarios (tests/e2e): real e2e-server,
# e2e-client and e2e-control-plane processes over real sockets. Linux only;
# `just test` runs them too.
e2e *args:
    cargo test -p grpc-compio-e2e {{args}}

# The soak run (#51): e2e-soak drives two servers and four clients (h2,
# steering, TLS, HTTP/3) with mixed traffic, then fails on failed calls,
# memory or descriptor growth, or p99 growth (thresholds and their reasons:
# tests/e2e/src/soak.rs). Report in soak-out/. The nightly runs 3 hours:
# `just soak --duration-secs 10800 --interval-secs 30`.
soak *args:
    cargo build --release -p grpc-compio-e2e --bins
    target/release/e2e-soak --out soak-out {{args}}

# Lint grpc-compio and the crates with client/server features with only the
# client, then with only the server: the clippy half of `features-check`, no
# tests (part of `ci-lite`). Then grpc-compio's `http1` without `http3`, with
# and without `tls`, which every other build turns on together (the library
# alone: the tests need `prost`).
features-lint: features-lint-sides features-lint-http1

features-lint-sides:
    for side in client server; do \
        echo "== $side only"; \
        cargo clippy -p grpc-compio --all-targets --no-default-features --features "$side,prost,io-uring,polling,tls,tls-webpki-roots,gzip,deflate,zstd,http3" -- -D warnings; \
        cargo clippy -p grpc-compio --all-targets --no-default-features --features "$side,prost,io-uring,polling,tls-aws-lc,http3" -- -D warnings; \
        cargo clippy -p grpc-compio --all-targets --no-default-features --features "$side,prost,io-uring,polling" -- -D warnings; \
        for crate in codegen-tests grpc-compio-health grpc-compio-reflection grpc-compio-types; do \
            cargo clippy -p "$crate" --all-targets --no-default-features --features "$side" -- -D warnings; \
        done; \
    done

# grpc-compio's `http1` without `http3`: without `tls`, then with it.
features-lint-http1:
    for tls in "" ",tls"; do \
        echo "== http1 without http3${tls:+, with tls}"; \
        cargo clippy -p grpc-compio --lib --no-default-features --features "server,io-uring,polling,http1$tls" -- -D warnings; \
    done

# Build, lint and test with only the client, then with only the server (the
# test binaries that need both sides are skipped; so are doctests, which
# often show both). Then the TLS tests on ring (`tls` without `tls-aws-lc`).
features-check: features-lint
    for side in client server; do \
        echo "== $side only: tests"; \
        cargo test -p grpc-compio --lib --tests --no-default-features --features "$side,prost,io-uring,polling"; \
    done
    # `just test` runs with every feature (scripts/dev/features.sh), so on
    # aws-lc-rs: the TLS tests again on ring, the provider of `tls` alone.
    cargo test -p grpc-compio --lib --test transport --features tls,tls-webpki-roots,http3 tls

# Build and lint the whole workspace on compio-sim, all targets and the sim
# features: only the sim-e2e crate's scenarios run there, but every crate must
# keep compiling with `--cfg compio_sim`.
sim-lint:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        cargo clippy --workspace --all-targets --features {{sim_features}} -- -D warnings

# Run the sim e2e scenarios ({{sim_e2e}}, the only tests that run on
# compio-sim), each seed twice to check that it replays (set
# COMPIO_SIM_CHECK_DETERMINISM=0 to run each once); `just sim-e2e 1000` runs
# 1000 seeds.
sim-e2e seeds="64" *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=${COMPIO_SIM_CHECK_DETERMINISM:-1} COMPIO_SIM_JOBS=${COMPIO_SIM_JOBS:-0} \
        cargo test -p {{sim_e2e}} {{ if args =~ "--release|--profile" { "" } else { "--profile " + sim_profile } }} {{args}}

# Run the sim e2e scenarios on `seeds` seeds starting at seed `first`, each
# twice (COMPIO_SIM_CHECK_DETERMINISM=0 runs each once); the nightly deep
# sweep shards this way, e.g. `just sim-shard 3000 1000 --release`.
sim-shard first seeds *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        COMPIO_SIM_FIRST_SEED={{first}} COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=${COMPIO_SIM_CHECK_DETERMINISM:-1} COMPIO_SIM_JOBS=${COMPIO_SIM_JOBS:-0} \
        cargo test -p {{sim_e2e}} {{ if args =~ "--release|--profile" { "" } else { "--profile " + sim_profile } }} {{args}}

# The streaming stress scenarios (the `stress` module of the sim e2e crate,
# rt::sim::stress, #124) in release, each seed twice; `just sim-stress 2000`
# runs 2000 seeds.
sim-stress seeds="500" *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=${COMPIO_SIM_CHECK_DETERMINISM:-1} COMPIO_SIM_JOBS=${COMPIO_SIM_JOBS:-0} \
        cargo test --release -p {{sim_e2e}} --test scenarios stress:: {{args}}

# The chaos workloads (the `chaos` module of the sim e2e crate, #50), each
# seed twice, in release unless the args name a profile (`just sim-chaos 256
# --profile sim` reuses sim-e2e's build); a deep run is `just sim-chaos 4096`.
sim-chaos seeds="1024" *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=${COMPIO_SIM_CHECK_DETERMINISM:-1} COMPIO_SIM_JOBS=${COMPIO_SIM_JOBS:-0} \
        cargo test -p {{sim_e2e}} {{ if args =~ "--release|--profile" { "" } else { "--release" } }} --test scenarios chaos:: {{args}}

# Replay one seed of the sim e2e scenarios, e.g. `just sim-replay 10 keepalive`.
sim-replay seed *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        COMPIO_SIM_SEED={{seed}} cargo test -p {{sim_e2e}} {{ if args =~ "--release|--profile" { "" } else { "--profile " + sim_profile } }} {{args}}

# Coverage (issues #46, #114): cargo-llvm-cov on the stable toolchain with
# llvm-tools (`rustup component add llvm-tools-preview`). Library code of the
# published crates only: tests, benches, examples, interop, skills, in-src
# test files, generated code, build scripts and `publish = false` crates are
# left out. scripts/coverage-check.py (python3 >= 3.11, found by
# scripts/find-python.sh) then drops inline `#[cfg(test)]` modules,
# `// coverage: <kind> (<reason>)` markers and coverage-allowlist.toml, and
# fails below 100% lines or 97% regions per crate (COVERAGE_REPORT_ONLY=1
# reports without failing). Regions count each source region once, covered
# when any instantiation covers it; the raw per-instantiation count is
# printed beside it. Reports: target/coverage/.
cov_ignore := '(^|/)(tests|benches|examples|interop|skills)/|/src/(.*/)?(tests|[a-z0-9_]+_tests)\.rs$|/src/(.*/)?tests/|/pb\.rs$|(^|/)build\.rs$|/target/|/\.cargo/registry/|/\.rustup/|/nix/store/'

# Measure library coverage on compio (the `just test` features) and check it.
# COVERAGE_RUNS=n runs the tests n times into the same profiles, so a line
# counts as covered when any run covers it: a timing-dependent line one run
# misses doesn't fail the gate. CI uses 2.
coverage *args:
    cargo llvm-cov clean --workspace
    for run in $(seq "${COVERAGE_RUNS:-1}"); do cargo llvm-cov --workspace $(scripts/dev/features.sh) --no-report {{args}} || exit; done
    just _coverage-report target/coverage

# Summarize what a compio-sim run explored, from the lines its tests wrote
# with GRPC_COMPIO_SIM_REPORT=<dir>: tests, seeds, simulations, virtual time
# and each fault site's reaches and fires. `--require-fired all` (or a site's
# name) fails if a site never fired. CI appends it to the job summary.
sim-report dir *args:
    cargo run -q -p xtask -- sim-report {{dir}} {{args}}

# Write the last coverage run's lcov and JSON reports into `out` and check them.
_coverage-report out *check:
    mkdir -p {{out}}
    cargo llvm-cov report --ignore-filename-regex '{{cov_ignore}}' --lcov --output-path {{out}}/lcov.info
    cargo llvm-cov report --ignore-filename-regex '{{cov_ignore}}' --json --output-path {{out}}/coverage.json
    py=$(scripts/find-python.sh) && "$py" scripts/coverage-check.py {{out}}/lcov.info --json {{out}}/coverage.json \
        --output {{out}}/report.txt --uncovered {{check}}

# The coverage checker's own tests (no build).
coverage-check-test:
    py=$(scripts/find-python.sh) && "$py" -I -B scripts/test_coverage_check.py

# List new or changed gRFCs and new gRPC C++/Go/Java and tonic releases since
# the compatibility table's baseline (the weekly gRFC watch runs the same);
# `just grfc-watch update` moves the baseline once the table is updated.
grfc-watch mode="check":
    scripts/grfc-watch/check.sh {{mode}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps $(scripts/dev/features.sh)

# Fail when a public item of grpc-compio isn't named in the public API test
# (tests/api/public_api.rs), which keeps every public path compiling (#218).
# It reads the item list from the docs `doc` builds.
public-api-names: doc
    scripts/dev/public-api-names.sh

# Build each published crate's docs the way docs.rs does: on nightly, with
# every feature (`[package.metadata.docs.rs]`), DOCS_RS=1 and `--cfg docsrs`
# for the crate itself (so the `doc_cfg` feature badges build), warnings as
# errors. It runs on the pinned api_nightly, as the CI job does, so a broken
# newest nightly can't fail it; bumping the pin is a commit of its own.
# `toolchain` picks another one, e.g. `just docs-rs nightly` for the newest.
docs-rs toolchain=api_nightly:
    #!/usr/bin/env bash
    set -euo pipefail
    for crate in {{published}}; do
        echo "docs-rs: $crate"
        DOCS_RS=1 scripts/dev/with-toolchain.sh "{{toolchain}}" \
            cargo rustdoc -p "$crate" $(scripts/dev/features.sh "$crate") -- --cfg docsrs -D warnings
    done

# The public API snapshots: cargo-public-api and the nightly whose rustdoc JSON
# it reads. The Public API workflow reads both from here, so local snapshots
# match CI. The docs.rs build (`just docs-rs`, the docs-rs job) uses the same
# nightly.
api_tool := "0.53.0"
api_nightly := "nightly-2026-12-01"

# Regenerate the public API snapshots in api/, one file per published crate
# (CONTRIBUTING.md says how to install the pinned tool and nightly). The
# nightly comes from rustup, or straight from $RUSTUP_HOME/toolchains when
# there is no rustup proxy (scripts/dev/with-toolchain.sh).
# The snapshots are written to a temporary directory and moved into api/ only
# when every crate succeeded, so a failed run leaves api/ untouched.
api-snapshot:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo public-api --version | grep -qx "cargo-public-api {{api_tool}}" \
        || { echo "api-snapshot needs cargo-public-api {{api_tool}}: cargo install cargo-public-api --version {{api_tool}} --locked"; exit 1; }
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    for crate in {{published}}; do
        scripts/dev/with-toolchain.sh "{{api_nightly}}" cargo public-api -p "$crate" $(scripts/dev/features.sh "$crate") -ss --color never > "$tmp/$crate.txt"
    done
    mkdir -p api
    for crate in {{published}}; do mv "$tmp/$crate.txt" "api/$crate.txt"; done

# Fail when a published crate's public API differs from its snapshot in api/.
api-check: api-snapshot
    @if ! git diff --quiet -- api/ || [ -n "$(git ls-files --others --exclude-standard -- api/)" ]; then \
        git --no-pager diff -- api/; git ls-files --others --exclude-standard -- api/; \
        echo "The public API changed: run 'just api-snapshot' and commit api/."; exit 1; \
    fi

# cargo-semver-checks, pinned so local runs match CI.
semver_tool := "0.52.0"

# Breaking changes a release makes on purpose, by baseline tag (see the file).
semver_exceptions := "scripts/release/semver-exceptions.txt"

# Check each published crate's API against the previous release with
# cargo-semver-checks: a patch version may not change the API, and a minor
# one (0.x) is free to break it. The release type comes from the workspace
# version, so main carries the next version right after a release.
# `baseline` defaults to the newest v* tag below the workspace version, so
# main (0.9.0) compares with the latest 0.8.x release from its release branch,
# a release branch with its previous patch, and a tagged release with the one
# before it.
# A published crate that the baseline doesn't have yet is skipped, with a note.
# A failure listed in `semver_exceptions` for the baseline compared with (a
# documented break a patch release makes on purpose) doesn't fail the check;
# any other failure does.
semver-check baseline="":
    #!/usr/bin/env bash
    set -euo pipefail
    cargo semver-checks --version | grep -qx "cargo-semver-checks {{semver_tool}}" \
        || { echo "semver-check needs cargo-semver-checks {{semver_tool}}: cargo install cargo-semver-checks --version {{semver_tool}} --locked"; exit 1; }
    version=$(cargo metadata --no-deps --format-version 1 \
        | jq -r '.packages[] | select(.name == "grpc-compio") | .version')
    baseline="{{baseline}}"
    if [ -z "$baseline" ]; then
        for tag in $(git tag --list 'v[0-9]*' --sort=-v:refname); do
            if [ "${tag#v}" != "$version" ] \
                && [ "$(printf '%s\n%s\n' "${tag#v}" "$version" | sort -V | head -n 1)" = "${tag#v}" ]; then
                baseline=$tag; break
            fi
        done
    fi
    [ -n "$baseline" ] || { echo "semver-check: no release tag to compare with (fetch the tags)"; exit 1; }
    echo "semver-check: $version against $baseline"
    # A crate new since the baseline has nothing to compare with: skip it.
    released=$(git grep -h -E '^name = "' "$baseline" -- '*/Cargo.toml' | sed -E 's/^name = "([^"]+)".*/\1/')
    # Crates with a feature that needs the patched OpenTelemetry SDK
    # (scripts/dev/features.sh) are checked with their default features.
    patched=$(scripts/dev/features.sh --patched-crates)
    args=()
    default_args=()
    for crate in {{published}}; do
        if grep -qx "$crate" <<<"$patched" && grep -qx "$crate" <<<"$released"; then
            default_args+=(-p "$crate")
        elif grep -qx "$crate" <<<"$released"; then
            args+=(-p "$crate")
        else
            echo "semver-check: skipping $crate, new since $baseline"
        fi
    done
    out=$(mktemp)
    trap 'rm -f "$out"' EXIT
    status=0
    # Without CARGO_TARGET_DIR: set, it would send the baseline's and the current
    # rustdoc JSON to one target/doc, and the check could read either for both.
    (
        set +e
        env -u CARGO_TARGET_DIR cargo semver-checks check-release "${args[@]}" --all-features --baseline-rev "$baseline" 2>&1
        first=$?
        second=0
        if [ ${#default_args[@]} -gt 0 ]; then
            env -u CARGO_TARGET_DIR cargo semver-checks check-release "${default_args[@]}" --default-features --baseline-rev "$baseline" 2>&1
            second=$?
        fi
        exit $(( first != 0 || second != 0 ))
    ) | tee "$out" || status=$?
    [ "$status" -ne 0 ] || exit 0
    # A documented break a release makes on purpose (see the file) passes,
    # but only when every failure is one listed for this baseline.
    allowed=$(awk -v base="$baseline" '$1 == base { print $2, $3, $4 }' {{semver_exceptions}})
    [ -n "$allowed" ] || exit "$status"
    failed=$(sed -E 's/\x1b\[[0-9;]*m//g' "$out" | awk '
        $1 == "Checking" { crate = $2 }
        /^--- failure / { lint = $3; sub(/:$/, "", lint); listing = 0 }
        /^Failed in:/ { listing = 1; next }
        listing && /^  [^ ]/ { item = $2; sub(/,$/, "", item); print crate, lint, item; next }
        listing { listing = 0 }
    ' | sort -u)
    [ -n "$failed" ] || exit "$status"
    unexpected=$(comm -23 <(echo "$failed") <(echo "$allowed" | sort -u))
    if [ -n "$unexpected" ]; then
        echo "semver-check: breaking changes not listed in {{semver_exceptions}} for $baseline:"
        echo "$unexpected" | sed 's/^/  /'
        exit "$status"
    fi
    echo "semver-check: every failure above is a documented break against $baseline ({{semver_exceptions}}):"
    echo "$failed" | sed 's/^/  /'

# cargo-deny and cargo-audit, pinned so local runs match CI.
deny_tool := "0.22.3"
audit_tool := "0.23.0"

# Check the dependency graph against deny.toml with cargo-deny: licenses,
# banned and duplicate crates, and sources. No build, only `cargo metadata`.
deny:
    @cargo deny --version | grep -qx "cargo-deny {{deny_tool}}" \
        || { echo "deny needs cargo-deny {{deny_tool}}: cargo install cargo-deny --version {{deny_tool}} --locked"; exit 1; }
    cargo deny --locked check licenses bans sources

# Check Cargo.lock against the RustSec advisory database: vulnerabilities
# (cargo-audit), plus unmaintained crates and yanked versions (cargo-deny,
# deny.toml). A new advisory can appear any day, so CI runs this daily and on
# pull requests that change the dependencies, not on every pull request.
advisories:
    @cargo deny --version | grep -qx "cargo-deny {{deny_tool}}" \
        || { echo "advisories needs cargo-deny {{deny_tool}}: cargo install cargo-deny --version {{deny_tool}} --locked"; exit 1; }
    @cargo audit --version | grep -qE "^cargo-audit(-audit)? {{audit_tool}}$" \
        || { echo "advisories needs cargo-audit {{audit_tool}}: cargo install cargo-audit --version {{audit_tool}} --locked"; exit 1; }
    cargo deny --locked check advisories
    cargo audit --deny warnings

# Everything a change must pass before it lands.
check: fmt-check module-files layout-check file-size no-downstream-names lint test features-check sim-lint sim-e2e doc public-api-names

# What CI builds, compiled and linted but not tested: run it before every push
# (CONTRIBUTING.md, "Before you push"). Every configuration CI builds, with
# the same flags: fmt and the no-build checks; clippy with default features and
# with all of them; the client-only and server-only builds (`features-lint`);
# the whole workspace under `--cfg compio_sim` (`sim-lint`, which also covers
# the msrv job's `sim-check-default` configuration on stable); the docs and the
# public API test's list of names (`public-api-names`); and the polling-driver
# test build. Takes minutes; the tests run in CI.
ci-lite: fmt-check module-files layout-check file-size no-downstream-names coverage-check-test lint-default lint features-lint sim-lint doc public-api-names
    RUSTFLAGS="-D warnings" just test-polling --no-run

# Build every skill crate and run its examples (scripts/examples.sh).
examples *args:
    scripts/examples.sh {{args}}

# The nightly toolchain fuzzing, Miri and the sanitizers build with.
nightly_toolchain := api_nightly

# The fuzz targets build for the host: a cargo-fuzz built for musl (as CI's
# prebuilt one is) would pick musl, where AddressSanitizer can't link.
fuzz_host := "$(rustc -vV | sed -n 's/^host: //p')"

# Fuzz `target` for `seconds` (needs cargo-fuzz): `just fuzz framing 300`.
# Crashes land in fuzz/artifacts/<target>/; `just fuzz-list` names the targets.
fuzz target seconds="60":
    scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo fuzz run --target "{{fuzz_host}}" {{target}} -- -max_total_time={{seconds}} -max_len=8192 -rss_limit_mb=2048

# Shrink `target`'s corpus to the inputs that each reach new code.
fuzz-cmin target:
    scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo fuzz cmin --target "{{fuzz_host}}" {{target}} fuzz/corpus/{{target}}

# List the fuzz targets.
fuzz-list:
    @scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo fuzz list

# Add what the unit tests parse to the fuzz corpora, keeping only inputs that
# reach new code (needs cargo-fuzz).
fuzz-seeds:
    rm -rf target/fuzz-seeds
    GRPC_COMPIO_FUZZ_SEEDS="$PWD/target/fuzz-seeds" cargo test -p grpc-compio -p grpc-compio-xds --all-features --lib
    for dir in target/fuzz-seeds/*/; do \
        t=$(basename "$dir"); mkdir -p "fuzz/corpus/$t"; \
        scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo fuzz run --target "{{fuzz_host}}" "$t" "fuzz/corpus/$t" "$dir" -- -merge=1; \
    done

# Miri over the tests of the code that uses `unsafe`: metadata (casts
# between HeaderName/HeaderValue and our wrappers, unchecked values) and the
# codec buffers (BufMut). Not run: transport/http3/reuseport.rs (a
# setsockopt syscall), rt::tcp_info (a getsockopt(TCP_INFO) syscall; its
# tests open real sockets) and anything on the compio runtime (io_uring and
# polling syscalls, which Miri cannot run); compression stays off, since zstd
# is C.
miri:
    scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo miri test -p grpc-compio --lib -- metadata:: codec::

# The test suite (library and integration tests, on compio) under a
# sanitizer: `just sanitize address` or `just sanitize thread`. For
# ThreadSanitizer the standard library is rebuilt with it (-Zbuild-std), as it
# needs; it runs on x86_64 (and aarch64 kernels with 39, 42 or 48-bit
# address spaces). Its suppressions, each with its reason, are in
# scripts/dev/tsan-suppressions.txt.
sanitize sanitizer *args:
    RUSTFLAGS="-Zsanitizer={{sanitizer}}" CARGO_TARGET_DIR=target/san-{{sanitizer}} \
        TSAN_OPTIONS="suppressions=$PWD/scripts/dev/tsan-suppressions.txt ${TSAN_OPTIONS:-}" \
        scripts/dev/with-toolchain.sh "{{nightly_toolchain}}" cargo test {{ if sanitizer == "thread" { "-Zbuild-std" } else { "" } }} --target "$(rustc -vV | sed -n "s/^host: //p")" \
        --workspace --exclude benches $(scripts/dev/features.sh --exclude benches) --lib --tests {{args}}

# Build grpc-compio's interop client and server.
interop-build:
    cargo build --release -p grpc-compio-interop

# Run the interop matrix against gRPC C++, grpc-go, tonic and grpc-rust.
interop *args: interop-build
    scripts/interop/validate.sh {{args}}

# Run the retry and hedging scenarios against grpc-compio's interop server.
interop-retry *args: interop-build
    scripts/interop/retry.sh {{args}}

# Run the HTTP CONNECT proxy cases through our proxy (build it with scripts/interop/build-go.sh).
interop-proxy *args: interop-build
    scripts/interop/proxy.sh {{args}}

# Routing by the request message: grpc-go's stock interop client runs its
# test cases against interop-server --slots=4, which routes every call by its
# first message (needs scripts/interop/build-go.sh).
interop-by-message *args: interop-build
    scripts/interop/by-message.sh {{args}}

# Steering interop: stock grpc-go, grpc-java and grpc-js clients steer calls
# to their owner slot on interop-steer-server (Go, and Docker for Java and Node).
interop-steer *args: interop-build
    scripts/interop/build-go.sh
    scripts/interop/build-steer.sh
    scripts/interop/steer.sh {{args}}

# Compare the gRFC A66 metrics of grpc-compio's client and server with gRPC C++'s (Docker).
interop-obs *args: interop-build
    scripts/interop/build-cpp.sh
    scripts/interop/build-cpp-observability.sh
    scripts/interop/obs.sh {{args}}

# Trace propagation interop (gRFC A72): one trace through grpc-compio and grpc-go or grpc-java,
# both ways, over traceparent and grpc-trace-bin (needs build-go.sh and build-java-tracepeer.sh).
interop-tracing *args: interop-build
    scripts/interop/tracing.sh {{args}}

# Load-balancing interop: our client spreads calls over several Go, C++ and
# grpc-compio servers.
interop-lb *args: interop-build
    scripts/interop/lb.sh {{args}}

# grpclb interop: our client, with the grpclb policy, behind grpc-go's fake
# balancer (build it with scripts/interop/build-go.sh).
interop-grpclb *args: interop-build
    scripts/interop/grpclb.sh {{args}}

# Run the xDS interop cases through grpc-compio's control plane: grpc-go and
# grpc-compio xDS clients, then grpc-go clients against grpc-compio xDS servers.
interop-xds *args:
    scripts/interop/xds/build.sh
    scripts/interop/xds/run-all.sh {{args}}

# Run the benchmarks against tonic.
bench *args:
    benches/run.sh {{args}}

# Run gRPC's benchmark scenarios with C++'s qps driver: grpc-compio's and
# C++'s workers as servers and clients (builds the worker first).
bench-qps *args:
    cargo build --release -p benches --bin qps-worker
    benches/qps/run.sh {{args}}

# Compare two builds of the benchmark binaries (directories holding
# compio-server, compio-client and, in the head one, bench-compare) in paired
# rounds, and flag regressions.
bench-regress base head:
    benches/regress.sh {{base}} {{head}}

# Compare the benchmark server of two git refs (e.g. v0.11.1 main), both
# driven by one client build (CLIENT=base by default); builds each ref in a
# temporary worktree. Set ROUNDS, CLIENT, MAX_LOAD and more as in the script.
bench-versions base head:
    benches/versions.sh {{base}} {{head}}

# Check that every published crate packages and builds.
publish-check:
    cargo publish --dry-run --workspace

# Publish the crates to crates.io, in dependency order (needs CARGO_REGISTRY_TOKEN).
publish:
    #!/usr/bin/env bash
    set -euo pipefail
    # A rerun skips the crates this version already published.
    version=$(cargo metadata --no-deps --format-version 1 \
        | jq -r '.packages[] | select(.name == "grpc-compio") | .version')
    for crate in {{published}}; do
        if curl -sf -A "grpc-compio-release (github.com/mattisonchao/grpc-compio)" \
            "https://crates.io/api/v1/crates/$crate/$version" > /dev/null; then
            echo "$crate $version is already on crates.io; skipping"
        else
            cargo publish -p "$crate"
        fi
    done

# What a release must pass locally: the full check, semver against the last
# release, the docs.rs build, interop and packaging. The deep sweep of the sim
# e2e scenarios runs nightly, and the release workflow publishes only a commit
# whose CI passed.
release-check: check semver-check docs-rs interop publish-check

# Check that relative links in the Markdown files point at files that exist.
doc-links:
    python3 scripts/doc-links.py

# Fail if a file names a downstream project (scripts/dev/downstream-names).
no-downstream-names:
    scripts/dev/no-downstream-names.sh

# `just release-notes 0.9.0`: the milestone's closed issues and the commits since
# the last tag, grouped by label; the entry's Highlights and Upgrading are kept.
# Draft a milestone's CHANGELOG.md entry and release notes
release-notes milestone *since:
    scripts/release/notes.sh {{milestone}} {{since}}

# `just release-prep 0.13.1`: on main (X.Y.0) or release/X.Y (a patch), set the
# version, draft and date the CHANGELOG entry, move SECURITY.md and the
# snippets for a new minor, and commit it on a new release-prep/X.Y.Z branch
# (RELEASING.md). `--here` commits on the current branch.
# Make a release pull request's commit
release-prep *args:
    scripts/release/prep.sh {{args}}

# `just release-tag 0.13.1 --push`: after the release pull request merged and
# CI passed on it, tag its commit and push the tag, which publishes the
# release. Without `--push` it only checks and prints the commands.
# Tag a merged release
release-tag version *flags:
    scripts/release/tag.sh {{flags}} {{version}}

# Set every crate's version and the lockfiles, e.g. when main moves to the
# next minor right after a release: `just release-version 0.14.0`.
release-version version:
    scripts/release/version.sh {{version}}

# Check that README.md's platform table names the runners CI tests on.
platforms:
    scripts/dev/platforms.sh
