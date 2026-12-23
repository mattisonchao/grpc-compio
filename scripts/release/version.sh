#!/usr/bin/env bash
# Sets every crate's version: the workspace version and the workspace's
# own crates in [workspace.dependencies] (Cargo.toml), then the lockfiles
# that list them (Cargo.lock, fuzz/Cargo.lock, tests/otel-histograms/Cargo.lock).
#
#   scripts/release/version.sh X.Y.Z
#
# Used by `just release-prep` (prep.sh), and on its own right after a minor
# release, when main moves to the next minor (`just release-version 0.14.0`,
# RELEASING.md). Changes files only; it commits nothing.
set -euo pipefail

new=${1:?usage: scripts/release/version.sh X.Y.Z}
[[ $new =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "version.sh: '$new' is not X.Y.Z" >&2; exit 2; }
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

old=$(awk '/^\[workspace\.package\]/ { on = 1; next } /^\[/ { on = 0 } on && /^version = / { gsub(/"/, "", $3); print $3; exit }' Cargo.toml)
[ -n "$old" ] || { echo "version.sh: no [workspace.package] version in Cargo.toml" >&2; exit 1; }
if [ "$old" = "$new" ]; then
    echo "version.sh: every crate is already $new"
    exit 0
fi

# [workspace.package] version, and `grpc-compio* = { version = "OLD", path = ...`.
old_re=${old//./\\.}
sed -i.bak \
    -e "/^\[workspace\.package\]/,/^\[/ s/^version = \"$old_re\"$/version = \"$new\"/" \
    -e "s/^\(grpc-compio[a-z-]* = { version = \)\"$old_re\"\(, path = \)/\1\"$new\"\2/" \
    Cargo.toml
rm -f Cargo.toml.bak
if grep -n "\"$old_re\"" Cargo.toml; then
    echo "version.sh: Cargo.toml still names $old (above); set it by hand" >&2
    exit 1
fi

# The lockfiles: only the workspace's own packages change.
cargo update --workspace
cargo update --workspace --manifest-path fuzz/Cargo.toml
cargo update --workspace --manifest-path tests/otel-histograms/Cargo.toml
echo "version.sh: $old -> $new in Cargo.toml and the lockfiles"
