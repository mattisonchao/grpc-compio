#!/usr/bin/env bash
# Compares two builds of the grpc-compio benchmark binaries on this machine,
# in paired, interleaved rounds, and flags regressions (see
# benches/src/compare.rs for the method).
#
#   benches/regress.sh BASE_BIN_DIR HEAD_BIN_DIR
#
# Each directory holds compio-server and compio-client built from one
# commit; HEAD_BIN_DIR also holds bench-compare. Every round runs every
# workload once on each build, base first in even rounds and head first in
# odd ones, so a slow drift on the machine hits both alike.
#
# Settings (environment):
#   ROUNDS=8           rounds (8: a regression needs at least 7 of them worse)
#   THREADS=2          server slots, and client slots (each)
#   DURATION=2         seconds measured per run
#   WARMUP=0.5         seconds run before measuring
#   WORKLOADS="rpc:size:concurrency:transport:routing ..." (default below)
#   QPS_THRESHOLD=0.10 P99_THRESHOLD=0.25 ALPHA=0.05
#   OUT=benches/regress  where raw.tsv, compare.md and compare.json go
#   FIELDS="key=value ..." extra fields for compare.json (commits, date)
#   CLIENT_DIR=        a directory whose compio-client drives BOTH servers
#                      (default: each side's own client). Set it when the
#                      two builds' clients differ, so that only the servers
#                      are compared (benches/versions.sh does).
#
# Exits with 1 when a workload regressed or broke, 2 on a usage error.
set -euo pipefail

if [ $# -ne 2 ]; then
    sed -n '2,28p' "$0" >&2
    exit 2
fi
BASE=$1
HEAD=$2
ROUNDS=${ROUNDS:-8}
THREADS=${THREADS:-2}
DURATION=${DURATION:-2}
WARMUP=${WARMUP:-0.5}
WORKLOADS=${WORKLOADS:-unary:0:16:h2:none unary:1024:256:h2:none unary:65536:16:h2:none server-stream:1024:16:h2:none ping-pong:1024:16:h2:none unary:1024:16:h3:none unary:0:256:h2:hop unary:0:256:h2:steer}
OUT=${OUT:-benches/regress}
PORT=${PORT:-52051}
CLIENT_DIR=${CLIENT_DIR:-}

mkdir -p "$OUT"
RAW=$OUT/raw.tsv
: > "$RAW"
TLS=$(mktemp -d)
LOG=$(mktemp)
SERVER=
cleanup() {
    if [ -n "$SERVER" ]; then kill "$SERVER" 2>/dev/null || true; fi
    rm -rf "$TLS" "$LOG"
}
trap cleanup EXIT

port=$PORT
# attempt BIN_DIR RPC SIZE CONCURRENCY TRANSPORT ROUTING: sets LINE to the
# RESULT line, or to nothing if the server or the client failed. (Not in a
# subshell: it keeps `port` and `SERVER` up to date for the next run and
# for the cleanup.)
attempt() {
    local bin=$1 rpc=$2 size=$3 conc=$4 transport=$5 routing=$6
    # Two ports per run: `--routing bridge` puts its far end on port + 1.
    port=$((port + 2))
    "$bin/compio-server" --addr "127.0.0.1:$port" --threads "$THREADS" \
        --transport "$transport" --routing "$routing" --tls-dir "$TLS" 2>"$LOG" &
    SERVER=$!
    local up=
    # Up to 20 s: a loaded machine can be slow to start a process.
    for _ in $(seq 400); do
        if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then up=1; break; fi
        sleep 0.05
    done
    LINE=
    if [ -n "$up" ]; then
        LINE=$(timeout $((${DURATION%.*} + 30)) "${CLIENT_DIR:-$bin}/compio-client" --addr "127.0.0.1:$port" \
            --threads "$THREADS" --rpc "$rpc" --size "$size" --concurrency "$conc" \
            --transport "$transport" --routing "$routing" --tls-dir "$TLS" \
            --duration "$DURATION" --warmup "$WARMUP" 2>/dev/null | grep '^RESULT' || true)
    fi
    if ! kill -0 "$SERVER" 2>/dev/null; then LINE=; fi
    kill "$SERVER" 2>/dev/null || true
    wait "$SERVER" 2>/dev/null || true
    SERVER=
}

# run ROUND SIDE BIN_DIR RPC SIZE CONCURRENCY TRANSPORT ROUTING
run() {
    local round=$1 side=$2 bin=$3 rpc=$4 size=$5 conc=$6 transport=$7 routing=$8
    attempt "$bin" "$rpc" "$size" "$conc" "$transport" "$routing"
    if [ -z "$LINE" ]; then
        # Once more: a crash fails again, a slow start on a loaded machine
        # usually doesn't.
        echo "round $round $side $rpc $size $conc $transport $routing failed; retrying" >&2
        attempt "$bin" "$rpc" "$size" "$conc" "$transport" "$routing"
    fi
    local line=$LINE
    if [ -z "$line" ]; then
        # A failed run: no numbers. bench-compare counts it against the side.
        local name=$rpc
        [ "$transport" = h2 ] || name=$name/$transport
        [ "$routing" = none ] || name=$name/$routing
        line=$(printf 'RESULT\tgrpc-compio\t%s\t%s\t%s\t-\t-\t-\t-\t-' "$name" "$size" "$conc")
    fi
    printf '%s\t%s\t%s\n' "$round" "$side" "$line" | tee -a "$RAW"
}

for round in $(seq 0 $((ROUNDS - 1))); do
    for w in $WORKLOADS; do
        IFS=: read -r rpc size conc transport routing <<< "$w"
        if [ $((round % 2)) -eq 0 ]; then
            run "$round" base "$BASE" "$rpc" "$size" "$conc" "$transport" "$routing"
            run "$round" head "$HEAD" "$rpc" "$size" "$conc" "$transport" "$routing"
        else
            run "$round" head "$HEAD" "$rpc" "$size" "$conc" "$transport" "$routing"
            run "$round" base "$BASE" "$rpc" "$size" "$conc" "$transport" "$routing"
        fi
    done
done

fields=()
for f in ${FIELDS:-}; do fields+=(--field "$f"); done
[ -z "$CLIENT_DIR" ] || fields+=(--field "client_dir=$CLIENT_DIR")
fields+=(--field "load=$(cut -d ' ' -f 1-3 /proc/loadavg)" --field "cpus=$(nproc)")
"$HEAD/bench-compare" --input "$RAW" --markdown "$OUT/compare.md" --json "$OUT/compare.json" \
    --qps-threshold "${QPS_THRESHOLD:-0.10}" --p99-threshold "${P99_THRESHOLD:-0.25}" \
    --alpha "${ALPHA:-0.05}" "${fields[@]}"
