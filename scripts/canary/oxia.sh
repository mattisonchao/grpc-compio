#!/usr/bin/env bash
# The Oxia canary: builds and tests Oxia's Rust workspace
# (github.com/oxia-db/oxia) against this checkout of grpc-compio.
#
#   scripts/canary/oxia.sh <oxia-dir> [recipe ...]
#
# Clones Oxia's main into <oxia-dir> unless a checkout is already there
# (OXIA_REF picks another branch or tag), points its grpc-compio dependencies
# at this checkout, and runs Oxia's own just recipes, by default `rust-test`,
# `rust-lint`, `sim-check` and `sim-test`. Oxia pins grpc-compio by version
# from crates.io; a `[patch]` stops applying once main's version leaves that
# requirement (0.8 -> 0.9), so the dependency itself is rewritten to a path.
# compio-dst, compio-dst-io and compio-sim take grpc-compio's exact pins, as
# Oxia's simulated build needs the same compio-sim as grpc-compio.
#
# The tests need Go (the gRPC interop tests build grpc-go's side) and no
# services: every server runs in the test process on loopback.
set -euo pipefail

usage() { echo "usage: $0 <oxia-dir> [recipe ...]" >&2; exit 2; }
[ $# -ge 1 ] || usage
oxia=$1
shift
recipes=("$@")
[ ${#recipes[@]} -gt 0 ] || recipes=(rust-test rust-lint sim-check sim-test)

here=$(cd "$(dirname "$0")/../.." && pwd)

if [ ! -d "$oxia/.git" ]; then
    git clone --depth 1 --branch "${OXIA_REF:-main}" https://github.com/oxia-db/oxia.git "$oxia"
fi
cd "$oxia"
echo "oxia $(git rev-parse --short HEAD), grpc-compio $(git -C "$here" rev-parse --short HEAD)"

# The exact pin of one of grpc-compio's workspace dependencies, e.g. =0.2.1.
pin() {
    sed -n "s/^$1 = { *version = \"\(=[^\"]*\)\".*/\1/p" "$here/Cargo.toml"
}

# Every grpc-compio crate in Oxia's [workspace.dependencies] becomes a path
# dependency on this checkout; its features stay.
crates=$(sed -n 's/^\(grpc-compio[a-z-]*\) = .*/\1/p' Cargo.toml)
[ -n "$crates" ] || { echo "no grpc-compio dependency in $oxia/Cargo.toml" >&2; exit 1; }
for crate in $crates; do
    [ -f "$here/crates/$crate/Cargo.toml" ] || { echo "$crate: not a crate of this workspace" >&2; exit 1; }
    sed -i.orig "s#^$crate = { *version = \"[^\"]*\"#$crate = { path = \"$here/crates/$crate\"#" Cargo.toml
done
for dep in compio-dst compio-dst-io compio-sim; do
    want=$(pin "$dep")
    [ -n "$want" ] || continue
    sed -i "s#^$dep = { *version = \"[^\"]*\"#$dep = { version = \"$want\"#; s#^$dep = \"[^\"]*\"#$dep = \"$want\"#" Cargo.toml
done
rm -f Cargo.toml.orig
git --no-pager diff -- Cargo.toml

# Resolve once, so that Cargo.lock takes the new sources and the recipes'
# `--locked` holds; then check that grpc-compio comes from this checkout.
cargo metadata --format-version 1 > /dev/null
source=$(cargo pkgid grpc-compio)
case "$source" in
    "path+file://$here/"*) echo "grpc-compio: $source" ;;
    *) echo "grpc-compio resolves to $source, not $here" >&2; exit 1 ;;
esac

failed=()
for recipe in "${recipes[@]}"; do
    echo "::group::just $recipe"
    start=$SECONDS
    if just "$recipe"; then status=ok; else status=FAILED; failed+=("$recipe"); fi
    echo "::endgroup::"
    echo "just $recipe: $status in $((SECONDS - start))s"
done
if [ ${#failed[@]} -gt 0 ]; then
    echo "Oxia canary failed: ${failed[*]}" >&2
    exit 1
fi
