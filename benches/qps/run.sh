#!/usr/bin/env bash
# gRPC's benchmark scenarios, run by gRPC C++'s qps_json_driver, with
# grpc-compio's worker (benches/src/bin/qps_worker.rs) and C++'s qps_worker
# as servers and clients, and writes benches/qps/RESULTS.md.
#
#   benches/qps/run.sh [--pairs LIST] [--scenarios FILE] [--out FILE]
#
# Pairs are SERVER>CLIENT, each compio or cpp (default: every combination).
# The C++ driver and worker come from scripts/interop/build-cpp.sh (Docker).
# grpc-compio's worker is built with `cargo build --release -p benches`.
# Settings (environment): PORT=14100, first worker port.
set -uo pipefail

cd "$(dirname "$0")/../.."
. scripts/interop/lib.sh

pairs="compio>compio,cpp>cpp,cpp>compio,compio>cpp"
scenarios=benches/qps/scenarios.json
out=benches/qps/RESULTS.md
while (($#)); do
  case "$1" in
    --pairs) pairs="$2"; shift 2 ;;
    --scenarios) scenarios="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

COMPIO_WORKER="${COMPIO_QPS_WORKER:-${CARGO_TARGET_DIR:-target}/release/qps-worker}"
DRIVER="${INTEROP_BIN}/cpp-qps-json-driver"
CPP_WORKER="${INTEROP_BIN}/cpp-qps-worker"
[[ -x "${COMPIO_WORKER}" ]] || die "build grpc-compio's worker: cargo build --release -p benches"
[[ -x "${DRIVER}" && -x "${CPP_WORKER}" ]] || die "build the C++ driver and worker: scripts/interop/build-cpp.sh"

port=${PORT:-14100}
pids=() containers=()
cleanup() {
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null; done
  for c in "${containers[@]}"; do docker rm -f "$c" >/dev/null 2>&1; done
}
trap cleanup EXIT

# Starts a worker of `impl` and sets `worker` to its address. (Not in a
# subshell: it keeps the port, pids and containers.)
start_worker() {
  port=$((port + 1))
  local logs="${INTEROP_CACHE}/logs"
  mkdir -p "${logs}"
  case "$1" in
    compio) "${COMPIO_WORKER}" --driver_port="${port}" >"${logs}/qps-worker-${port}.log" 2>&1 & pids+=($!) ;;
    cpp)
      local name="grpc-compio-qps-$$-${port}"
      containers+=("${name}")
      INTEROP_CONTAINER_NAME="${name}" "${CPP_WORKER}" --driver_port="${port}" \
        >"${logs}/qps-worker-${port}.log" 2>&1 &
      pids+=($!) ;;
  esac
  for _ in $(seq 1 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break
    sleep 0.1
  done
  worker="localhost:${port}"
}

rows=()
IFS=, read -r -a pair_list <<<"${pairs}"
for pair in "${pair_list[@]}"; do
  server_impl="${pair%%>*}" client_impl="${pair##*>}"
  start_worker "${server_impl}"; server="${worker}"
  start_worker "${client_impl}"; client="${worker}"
  for i in $(seq 0 $(($(jq '.scenarios | length' "${scenarios}") - 1))); do
    name=$(jq -r ".scenarios[$i].name" "${scenarios}")
    # An explicit server port, fresh for every run: C++'s worker picks port 0
    # through gRPC's test port server, which isn't running here.
    server_port=$((port + 100 + i))
    one=$(jq -c --argjson i "${i}" --argjson p "${server_port}" \
      '{scenarios: [.scenarios[$i] | .server_config.port = $p]}' "${scenarios}")
    log=$(QPS_WORKERS="${server},${client}" timeout 300 "${DRIVER}" --scenarios_json="${one}" 2>&1)
    qps=$(sed -n 's/.*report.cc.*\] QPS: \([0-9.]*\)$/\1/p' <<<"${log}" | head -n 1)
    lat=$(sed -n 's/.*Latencies (50\/90\/95\/99\/99.9%-ile): \(.*\) us$/\1/p' <<<"${log}")
    cpu=$(sed -n 's/.*Server Queries\/CPU-sec: \([0-9.]*\)$/\1/p' <<<"${log}")
    if [[ -z "${qps}" ]]; then
      why=$(grep -m 1 -E "^E[0-9]|^F[0-9]|UNIMPLEMENTED|Unimplemented" <<<"${log}" | sed 's/^[^]]*\] //' | cut -c 1-120)
      echo "  FAIL   ${name} ${server_impl} server, ${client_impl} client: ${why}"
      rows+=("| ${name} | ${server_impl} | ${client_impl} | failed: ${why//|/ } | | | |")
      continue
    fi
    IFS=/ read -r p50 _ _ p99 _ <<<"${lat}"
    echo "  ${name} ${server_impl} server, ${client_impl} client: ${qps} QPS, p50 ${p50} us, p99 ${p99} us"
    rows+=("| ${name} | ${server_impl} | ${client_impl} | ${qps%.*} | ${p50} | ${p99} | ${cpu%.*} |")
  done
  cleanup
  pids=() containers=()
  port=$((port + 200))
done

{
  echo "# gRPC benchmark scenarios"
  echo
  echo "Written by \`benches/qps/run.sh\` on $(date -u '+%Y-%m-%d %H:%M UTC'), commit \`$(git rev-parse --short HEAD 2>/dev/null || echo unknown)\`,"
  echo "with gRPC C++ ${GRPC_CPP_VERSION}'s \`qps_json_driver\`; scenarios in \`benches/qps/scenarios.json\`."
  echo "Workers on one machine ($(nproc) CPUs, $(uname -m)), over loopback; load average"
  echo "$(cut -d ' ' -f 1-3 /proc/loadavg) when the run ended. Latency in µs."
  echo
  echo "| Scenario | Server | Client | QPS | p50 | p99 | Server queries/CPU-s |"
  echo "| --- | --- | --- | --- | --- | --- | --- |"
  printf '%s\n' "${rows[@]}"
} >"${out}"
cat "${out}"
