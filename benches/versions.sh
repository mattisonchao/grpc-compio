#!/usr/bin/env bash
# Compares the grpc-compio benchmark server of two git refs (a release tag
# against main, or main against itself for the noise floor), with ONE
# client build driving both servers.
#
#   benches/versions.sh BASE_REF HEAD_REF
#   just bench-versions v0.11.1 main
#
# Each ref is checked out in a temporary worktree and its compio-server,
# compio-client and bench-compare are built in release mode and kept in
# $OUT/bin/<commit>, so a later run against the same commit skips the build.
# Then benches/regress.sh runs every workload in paired, interleaved rounds,
# with CLIENT_DIR set: a client from a different build than its server would
# mix client changes into the server comparison.
#
# Settings (environment), besides regress.sh's (ROUNDS, THREADS, DURATION,
# WARMUP, WORKLOADS, thresholds, PORT):
#   CLIENT=base         the build whose client drives both servers: base,
#                       head, or any other ref (built like the two sides).
#                       Pin it (CLIENT=v0.11.1) to compare later heads with
#                       the same client.
#   OUT=benches/versions  bin/ caches the builds; each run writes
#                       <base>-<head>/{raw.tsv,compare.md,compare.json}
#   BUILD_WRAPPER=      a command that runs each cargo build (for example a
#                       build-slot wrapper; it is run from the worktree root)
#   BUILD_ONLY=1        build (or find) the binaries and stop
#   MAX_LOAD=8          refuse to start when the 1-minute load average is
#                       higher (0: don't check); the numbers are noise on a
#                       busy machine
#
# The default workloads are regress.sh's plus the bridge (routing bridge)
# and forwarding (routing forward).
set -euo pipefail

if [ $# -ne 2 ]; then
    sed -n '2,30p' "$0" >&2
    exit 2
fi
cd "$(dirname "$0")/.."
REPO=$(pwd)
OUT=${OUT:-benches/versions}
CLIENT=${CLIENT:-base}
MAX_LOAD=${MAX_LOAD:-8}
BUILD_WRAPPER=${BUILD_WRAPPER:-}
export WORKLOADS=${WORKLOADS:-unary:0:16:h2:none unary:1024:256:h2:none unary:65536:16:h2:none server-stream:1024:16:h2:none ping-pong:1024:16:h2:none unary:1024:16:h3:none unary:0:256:h2:hop unary:0:256:h2:steer unary:0:256:h2:bridge unary:0:256:h2:forward}
mkdir -p "$OUT/bin"
OUT=$(cd "$OUT" && pwd)

# build REF: prints the directory holding REF's binaries, building them first
# unless they are already there.
build() {
    local sha dir wt target
    sha=$(git rev-parse --verify "$1^{commit}")
    dir=$OUT/bin/${sha:0:12}
    if [ -x "$dir/compio-server" ] && [ -x "$dir/compio-client" ] && [ -x "$dir/bench-compare" ]; then
        echo "$dir"
        return
    fi
    wt=$(mktemp -d "$OUT/worktree.XXXXXX")
    git worktree add -q --detach "$wt" "$sha" >&2
    echo "building $1 ($sha) in $wt" >&2
    # shellcheck disable=SC2086 # BUILD_WRAPPER may be a command with arguments
    (cd "$wt" && $BUILD_WRAPPER cargo build --release -p benches \
        --bin compio-server --bin compio-client --bin bench-compare >&2)
    # A wrapper may point the worktree's target/ somewhere else; the link
    # still leads to the binaries.
    target=${CARGO_TARGET_DIR:-$wt/target}
    rm -rf "$dir.tmp"
    mkdir -p "$dir.tmp"
    cp "$target"/release/{compio-server,compio-client,bench-compare} "$dir.tmp/"
    echo "$sha" > "$dir.tmp/commit"
    mv "$dir.tmp" "$dir"
    git worktree remove --force "$wt" >&2
    echo "$dir"
}

base=$(build "$1")
head=$(build "$2")
case "$CLIENT" in
    base) client=$base ;;
    head) client=$head ;;
    *) client=$(build "$CLIENT") ;;
esac

[ -z "${BUILD_ONLY:-}" ] || exit 0

load=$(cut -d ' ' -f 1 /proc/loadavg)
if [ "$MAX_LOAD" != 0 ] && awk -v l="$load" -v m="$MAX_LOAD" 'BEGIN { exit !(l > m) }'; then
    echo "load average $load is above MAX_LOAD=$MAX_LOAD: not measuring" >&2
    exit 3
fi

run=$OUT/$(basename "$base")-$(basename "$head")
echo "base $1 ($base), head $2 ($head), client $CLIENT ($client), load $load" >&2
CLIENT_DIR=$client OUT=$run \
    FIELDS="base=$1@$(cat "$base/commit") head=$2@$(cat "$head/commit") client=$CLIENT@$(cat "$client/commit") start_load=$load ${FIELDS:-}" \
    "$REPO/benches/regress.sh" "$base" "$head"
