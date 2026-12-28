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
# The client opens one connection per slot, and the kernel picks the slot of
# each: with two slots, half of the time both get the same one. Such a run
# measures something else (server-stream is 2.7 times slower), so it is run
# again, until the slots share the work.
#
# Settings (environment):
#   ROUNDS=8           rounds (8: a regression needs at least 7 of them worse)
#   THREADS=2          server slots, and client slots (each)
#   DURATION=2         seconds measured per run
#   WARMUP=0.5         seconds run before measuring
#   WORKLOADS="rpc:size:concurrency:transport:routing ..." (default below)
#   SPREAD_TRIES=6     how often a workload is run for the slots to share the
#                      work; the last run counts if they never do
#   PORT=11051         runs take the ports from here on, two each. Keep them
#                      below the ports the system gives to connections
#                      (Linux: 32768 and up): one held by an earlier run's
#                      connection keeps a server from starting
#   QPS_THRESHOLD=0.10 P99_THRESHOLD=0.25 ALPHA=0.05
#   OUT=benches/regress  where raw.tsv, compare.md and compare.json go
#   FIELDS="key=value ..." extra fields for compare.json (commits, date)
#   CLIENT_DIR=        a directory whose compio-client drives BOTH servers
#                      (default: each side's own client). Set it when the
#                      two builds' clients differ, so that only the servers
#                      are compared (benches/versions.sh does).
#
# A workload a build (or the client that drives it) doesn't know, such as a
# routing newer than the base, isn't run on that side: the comparison lists
# it as "new: no base", with the head's numbers when the head can run it.
#
# Exits with 1 when a workload regressed or broke, 2 on a usage error.
set -euo pipefail

if [ $# -ne 2 ]; then
    sed -n '2,42p' "$0" >&2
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
PORT=${PORT:-11051}
SPREAD_TRIES=${SPREAD_TRIES:-6}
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

# spread: whether the slots of the running server shared the work: each of
# its bench-N threads used at least 70% of the busiest one's CPU time. (Yes
# where there is no /proc to tell.)
spread() {
    local task
    for task in /proc/"$SERVER"/task/*; do
        if [[ $(cat "$task/comm" 2>/dev/null) = bench-* ]]; then
            sed 's/.*) //' "$task/stat" 2>/dev/null || true
        fi
    done | awk '{ t = $12 + $13; if (NR == 1 || t < min) min = t; if (t > max) max = t }
        END { exit !(min >= 0.7 * max) }'
}

port=$PORT
# attempt BIN_DIR RPC SIZE CONCURRENCY TRANSPORT ROUTING: sets LINE to the
# RESULT line, or to nothing if the server or the client failed, and SPREAD
# to 1 if the slots shared the work, or to nothing. (Not in a subshell: it
# keeps `port` and `SERVER` up to date for the next run and for the cleanup.)
attempt() {
    local bin=$1 rpc=$2 size=$3 conc=$4 transport=$5 routing=$6
    # Two ports per run: `--routing bridge` and `forward` put their far end
    # on port + 1.
    port=$((port + 2))
    "$bin/compio-server" --addr "127.0.0.1:$port" --threads "$THREADS" \
        --transport "$transport" --routing "$routing" --tls-dir "$TLS" 2>"$LOG" &
    SERVER=$!
    local up=
    # Up to 20 s: a loaded machine can be slow to start a process.
    for _ in $(seq 400); do
        if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then up=1; break; fi
        kill -0 "$SERVER" 2>/dev/null || break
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
    SPREAD=
    if spread; then SPREAD=1; fi
    kill "$SERVER" 2>/dev/null || true
    wait "$SERVER" 2>/dev/null || true
    SERVER=
}

# supports BIN_DIR RPC TRANSPORT ROUTING: whether the build's server and the
# client that drives it know the workload (an older build may lack a newer
# routing). Each binary parses the options and stops at the unknown one
# after them, without serving or calling.
supports() {
    local bin=$1 rpc=$2 transport=$3 routing=$4 exe out
    for exe in "$bin/compio-server" "${CLIENT_DIR:-$bin}/compio-client"; do
        out=$(timeout 10 "$exe" --rpc "$rpc" --transport "$transport" --routing "$routing" \
            --regress-probe 1 2>&1 || true)
        case $out in
            *"unknown rpc"* | *"unknown transport"* | *"unknown routing"*) return 1 ;;
        esac
    done
}

# run ROUND SIDE BIN_DIR RPC SIZE CONCURRENCY TRANSPORT ROUTING
run() {
    local round=$1 side=$2 bin=$3 rpc=$4 size=$5 conc=$6 transport=$7 routing=$8
    local name=$rpc
    [ "$transport" = h2 ] || name=$name/$transport
    [ "$routing" = none ] || name=$name/$routing
    if ! supports "$bin" "$rpc" "$transport" "$routing"; then
        # Not run: bench-compare reports a workload its base can't run as
        # new, and one only its head can't run as broken.
        echo "round $round $side $rpc $size $conc $transport $routing: not supported by this build or its client" >&2
        printf '%s\t%s\tRESULT\tgrpc-compio\t%s\t%s\t%s\tunsupported\t-\t-\t-\t-\n' \
            "$round" "$side" "$name" "$size" "$conc" | tee -a "$RAW"
        return
    fi
    attempt "$bin" "$rpc" "$size" "$conc" "$transport" "$routing"
    if [ -z "$LINE" ]; then
        # Once more: a crash fails again, a slow start on a loaded machine
        # usually doesn't.
        echo "round $round $side $rpc $size $conc $transport $routing failed; retrying (server: $(tail -n 1 "$LOG"))" >&2
        attempt "$bin" "$rpc" "$size" "$conc" "$transport" "$routing"
    fi
    local tries=1
    while [ -n "$LINE" ] && [ -z "$SPREAD" ] && [ "$tries" -lt "$SPREAD_TRIES" ]; do
        tries=$((tries + 1))
        attempt "$bin" "$rpc" "$size" "$conc" "$transport" "$routing"
    done
    local line=$LINE
    if [ -z "$line" ]; then
        # A failed run: no numbers. bench-compare counts it against the side.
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
