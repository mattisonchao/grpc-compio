#!/usr/bin/env bash
# Runs every workload on grpc-compio and on tonic, on this machine, and
# writes benches/RESULTS.md.
#
#   benches/run.sh
#
# Settings (environment):
#   THREADS=4        server slots, and client slots (each)
#   DURATION=1       seconds measured per workload
#   WARMUP=0.3       seconds run before measuring
#   RPCS="unary server-stream ping-pong"
#   SIZES="0 1024 65536"
#   CONCURRENCY="1 16 256"
#   FRAMEWORKS="compio tonic"
#   MEMORY_CAP_KB=2097152   address-space limit of each server (ulimit -v)
#   PORT=50051       workloads use the ports after it, one each
#   OUT=benches/RESULTS.md
#   GRPC_COMPIO_ADAPTIVE_WINDOW=1   grpc-compio with adaptive HTTP/2 windows
#   GRPC_COMPIO_TX_ZEROCOPY=16384   grpc-compio with zero-copy sends of 16 KiB or more, both ends
#   GRPC_COMPIO_BENCH_INTERCEPTOR=1  grpc-compio with a no-op interceptor on both sides (=hook: and a no-op hook)
#   GRPC_COMPIO_BENCH_CPU_PLACEMENT=spread  grpc-compio server slots pinned: unpinned (default), spread, pack, or a CPU list
#
# Each workload gets a fresh server, so the peak server memory (VmHWM) in
# the table is that workload's. A server that dies, for example by running
# into the memory cap, is reported in the table instead of a result.
set -euo pipefail

cd "$(dirname "$0")/.."
THREADS=${THREADS:-4}
DURATION=${DURATION:-1}
WARMUP=${WARMUP:-0.3}
RPCS=${RPCS:-unary server-stream ping-pong}
SIZES=${SIZES:-0 1024 65536}
CONCURRENCY=${CONCURRENCY:-1 16 256}
FRAMEWORKS=${FRAMEWORKS:-compio tonic}
MEMORY_CAP_KB=${MEMORY_CAP_KB:-2097152}
PORT=${PORT:-50051}
OUT=${OUT:-benches/RESULTS.md}

cargo build --release -p benches --features tonic --bins
BIN=${CARGO_TARGET_DIR:-target}/release

RAW=$(mktemp)
LOG=$(mktemp)
SERVER=
cleanup() {
    if [ -n "$SERVER" ]; then kill "$SERVER" 2>/dev/null || true; fi
    rm -f "$RAW" "$LOG"
}
trap cleanup EXIT

name() { if [ "$1" = compio ]; then echo grpc-compio; else echo tonic; fi; }

start_server() {
    (ulimit -v "$MEMORY_CAP_KB"; exec "$BIN/$1-server" --addr "127.0.0.1:$port" --threads "$THREADS") \
        2>"$LOG" &
    SERVER=$!
    for _ in $(seq 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then return 0; fi
        sleep 0.05
    done
    echo "the $1 server did not start: $(tail -n 1 "$LOG")" >&2
    return 1
}

# Peak resident memory of the server, in MiB.
server_peak() {
    awk '/^VmHWM/ { printf "%.0f", $2 / 1024 }' "/proc/$SERVER/status" 2>/dev/null || true
}

stop_server() {
    kill "$SERVER" 2>/dev/null || true
    wait "$SERVER" 2>/dev/null || true
    SERVER=
}

# Each workload gets its own port, so a server can't race the previous
# one's socket.
port=$PORT
for rpc in $RPCS; do
    for size in $SIZES; do
        for conc in $CONCURRENCY; do
            for fw in $FRAMEWORKS; do
                port=$((port + 1))
                start_server "$fw"
                line=$(timeout $((${DURATION%.*} + 30)) "$BIN/$fw-client" --addr "127.0.0.1:$port" \
                    --threads "$THREADS" --rpc "$rpc" --size "$size" --concurrency "$conc" \
                    --duration "$DURATION" --warmup "$WARMUP" 2>/dev/null | grep '^RESULT' || true)
                if kill -0 "$SERVER" 2>/dev/null; then
                    peak=$(server_peak)
                    note=
                else
                    # A partial run would be misleading: report no numbers.
                    peak=-
                    line=
                    why=$(grep -m 1 -E 'panicked|alloc|rror' "$LOG" || tail -n 1 "$LOG")
                    note="server died: $(echo "$why" | tr -d '|\t' | cut -c 1-160)"
                fi
                stop_server
                if [ -z "$line" ]; then
                    line=$(printf 'RESULT\t%s\t%s\t%s\t%s\t-\t-\t-\t-\t-' "$(name "$fw")" "$rpc" "$size" "$conc")
                    note=${note:-client failed or timed out}
                fi
                printf '%s\t%s\t%s\n' "$line" "$peak" "$note" | tee -a "$RAW"
            done
        done
    done
done

cpu_model=$(lscpu 2>/dev/null | awk -F: '/Vendor ID|Model name/ { sub(/^ +/, "", $2); if ($2 != "-") v = v (v ? " " : "") $2 } END { print v }')
{
    echo "# Benchmark results"
    echo
    echo "Written by \`benches/run.sh\` on $(date -u '+%Y-%m-%d %H:%M UTC'), commit \`$(git rev-parse --short HEAD 2>/dev/null || echo unknown)\`."
    echo
    echo "- CPUs: $(nproc) (${cpu_model:-unknown model}), $(uname -m)"
    echo "- Kernel: $(uname -sr)"
    echo "- Memory: $(awk '/MemTotal/ { printf "%.1f GiB", $2 / 1048576 }' /proc/meminfo)"
    echo "- Rust: $(rustc --version)"
    echo "- Load average when the run ended: $(cut -d " " -f 1-3 /proc/loadavg)"
    echo "- Server and client on the same machine over loopback, $THREADS cores each:"
    echo "  grpc-compio with one compio runtime and \`SO_REUSEPORT\` listener per slot,"
    echo "  tonic 0.14 on a tokio multi-thread runtime with $THREADS workers."
    echo "  Each client has one channel per slot."
    echo "- ${WARMUP} s warm-up, then ${DURATION} s measured per workload; a fresh server each time."
    echo "- Latency in µs. For server streaming, QPS counts received messages and latency is the"
    echo "  time between them. Concurrency is calls (or streams) in flight over all client slots."
    echo "- Short runs on a shared machine: treat differences under ~20% as noise."
    echo
    echo "## Throughput"
    echo
    echo "| RPC | Size (B) | Concurrency | grpc-compio QPS | tonic QPS | grpc-compio / tonic |"
    echo "|---|--:|--:|--:|--:|--:|"
    awk -F'\t' '
        { key = $3 "\t" $4 "\t" $5; if (!(key in seen)) { seen[key] = 1; order[++n] = key }
          qps[key, $2] = $6 }
        END {
            for (i = 1; i <= n; i++) {
                split(order[i], k, "\t")
                c = qps[order[i], "grpc-compio"]; t = qps[order[i], "tonic"]
                ratio = (c ~ /^[0-9]+$/ && t ~ /^[0-9]+$/ && t > 0) ? sprintf("%.2f", c / t) : "-"
                printf "| %s | %s | %s | %s | %s | %s |\n", k[1], k[2], k[3], c == "" ? "-" : c, t == "" ? "-" : t, ratio
            }
        }' "$RAW"
    echo
    echo "## Latency and server memory"
    echo
    echo "| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |"
    echo "|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|"
    awk -F'\t' '{ printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $3, $4, $5, $2, $6, $7, $8, $9, $10, $11, $12 }' "$RAW"
} > "$OUT.new"
# Keep the section benches/qps/run.sh writes (gRPC's benchmark scenarios).
if [ -f "$OUT" ] && grep -q '<!-- qps:start -->' "$OUT"; then
    { echo; sed -n '/<!-- qps:start -->/,/<!-- qps:end -->/p' "$OUT"; } >> "$OUT.new"
fi
mv "$OUT.new" "$OUT"
echo "wrote $OUT"
