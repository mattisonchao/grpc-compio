# Build, test and release tasks for grpc-compio. Run `just` to list them.

set shell := ["bash", "-euo", "pipefail", "-c"]

sim_flags := "--cfg grpc_compio_sim"

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Build everything.
build:
    cargo build --workspace --all-targets --all-features

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets --all-features -- -D warnings

# Run the tests on compio.
test *args:
    cargo test --workspace --all-features {{args}}

# Lint under the deterministic simulator.
sim-lint:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        cargo clippy --workspace --all-targets -- -D warnings

# Run the tests under the deterministic simulator; `just sim-test 1000` runs 1000 seeds.
sim-test seeds="64" *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        GRPC_COMPIO_SIM_SEEDS={{seeds}} cargo test --workspace {{args}}

# Replay one simulator seed, e.g. `just sim-replay 10 keepalive`.
sim-replay seed *args:
    RUSTFLAGS="{{sim_flags}}" RUSTDOCFLAGS="{{sim_flags}}" CARGO_TARGET_DIR=target/sim \
        GRPC_COMPIO_SIM_SEED={{seed}} cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features

# Everything a change must pass before it lands.
check: fmt-check lint test sim-lint sim-test doc

# Run the interop matrix against gRPC C++, grpc-go, tonic and grpc-rust.
interop *args:
    cargo build --release -p grpc-compio-interop
    scripts/interop/validate.sh {{args}}

# Run the benchmarks against tonic.
bench *args:
    benches/run.sh {{args}}

# Check that every published crate packages and builds.
publish-check:
    cargo publish --dry-run --workspace --exclude grpc-compio-otel

# Everything a release must pass: the full check, more simulator seeds, interop and packaging.
release-check: check (sim-test "1000") interop publish-check
