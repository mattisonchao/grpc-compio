#!/usr/bin/env bash
# gRPC's benchmark scenarios, run by gRPC C++'s qps_json_driver, with
# grpc-compio's worker (benches/src/bin/qps_worker.rs) against C++'s own
# qps_worker as the baseline, in interleaved rounds, and writes the summary
# into benches/RESULTS.md.
#
#   benches/qps/run.sh [--rounds N] [--pairs LIST] [--scenarios FILE]
#                      [--raw FILE] [--out FILE]
#
# Pairs are SERVER>CLIENT, each compio or cpp. The first pair is measured
# against the last (default compio>compio against cpp>cpp); add cpp>compio
# and compio>cpp to check the mixed pairs too. Each round runs every
# scenario once per pair, alternating which pair goes first, so a noisy
# machine hits both sides alike; the summary gives medians over the rounds
# and the paired ratio of the first pair to the last.
#
# The C++ driver and worker come from scripts/interop/build-cpp.sh (Docker);
# grpc-compio's worker from `cargo build --release -p benches` (or set
# COMPIO_QPS_WORKER). PORT=14100 sets the first port.
set -uo pipefail

cd "$(dirname "$0")/../.."
. scripts/interop/lib.sh

rounds=5
pairs="compio>compio,cpp>cpp"
scenarios=benches/qps/scenarios.json
raw=""
out=benches/RESULTS.md
while (($#)); do
  case "$1" in
    --rounds) rounds="$2"; shift 2 ;;
    --pairs) pairs="$2"; shift 2 ;;
    --scenarios) scenarios="$2"; shift 2 ;;
    --raw) raw="$2"; shift 2 ;;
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
  pids=() containers=()
}
trap cleanup EXIT

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
# Starts a worker of `impl` and sets `worker` to its address. (Not in a
# subshell: it keeps the port, pids and containers.)
start_worker() {
  port=$((port + 1))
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

IFS=, read -r -a pair_list <<<"${pairs}"
declare -A workers
for pair in "${pair_list[@]}"; do
  start_worker "${pair%%>*}"; s="${worker}"
  start_worker "${pair##*>}"; c="${worker}"
  workers[$pair]="${s},${c}"
done

count=$(jq '.scenarios | length' "${scenarios}")
tsv=$(mktemp)
server_port=$((port + 100))
for round in $(seq 1 "${rounds}"); do
  order=("${pair_list[@]}")
  if ((round % 2 == 0)); then
    order=()
    for ((k = ${#pair_list[@]} - 1; k >= 0; k--)); do order+=("${pair_list[k]}"); done
  fi
  for i in $(seq 0 $((count - 1))); do
    name=$(jq -r ".scenarios[$i].name" "${scenarios}")
    for pair in "${order[@]}"; do
      # A fresh explicit server port for every run: C++'s worker picks
      # port 0 through gRPC's test port server, which isn't running here.
      server_port=$((server_port + 1))
      one=$(jq -c --argjson i "${i}" --argjson p "${server_port}" \
        '{scenarios: [.scenarios[$i] | .server_config.port = $p]}' "${scenarios}")
      log=$(QPS_WORKERS="${workers[$pair]}" timeout 300 "${DRIVER}" --scenarios_json="${one}" 2>&1)
      qps=$(sed -n 's/.*report.cc.*\] QPS: \([0-9.e+]*\)$/\1/p' <<<"${log}" | head -n 1)
      lat=$(sed -n 's/.*Latencies (50\/90\/95\/99\/99.9%-ile): \(.*\) us$/\1/p' <<<"${log}")
      cpu=$(sed -n 's/.*Server Queries\/CPU-sec: \([0-9.e+]*\)$/\1/p' <<<"${log}")
      if [[ -z "${qps}" ]]; then
        why=$(grep -m 1 -E "^E[0-9]|^F[0-9]|UNIMPLEMENTED" <<<"${log}" | sed 's/^[^]]*\] //' | cut -c 1-100)
        echo "  round ${round} ${name} ${pair}: FAILED ${why}"
        printf '%s\t%s\t%s\tfail\t\t\t\n' "${round}" "${name}" "${pair}" >>"${tsv}"
        continue
      fi
      IFS=/ read -r p50 _ _ p99 _ <<<"${lat}"
      echo "  round ${round} ${name} ${pair}: ${qps} QPS, p50 ${p50} us, p99 ${p99} us"
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "${round}" "${name}" "${pair}" "${qps}" "${p50}" "${p99}" "${cpu}" >>"${tsv}"
    done
  done
done
cleanup
[[ -n "${raw}" ]] && cp "${tsv}" "${raw}"

first="${pair_list[0]}" last="${pair_list[${#pair_list[@]} - 1]}"
label() { local s="${1%%>*}" c="${1##*>}"; [[ "$s" == "$c" ]] && echo "${s/compio/grpc-compio}" || echo "${s/compio/grpc-compio} server, ${c/compio/grpc-compio} client"; }
summary=$(awk -F'\t' -v first="${first}" -v last="${last}" -v pairs="${pairs}" '
  function med(list,    n, a, i, j, t) {
    n = split(list, a, " ")
    for (i = 1; i <= n; i++) for (j = i + 1; j <= n; j++) if (a[j] + 0 < a[i] + 0) { t = a[i]; a[i] = a[j]; a[j] = t }
    if (n == 0) return ""
    return (n % 2) ? a[(n + 1) / 2] : (a[n / 2] + a[n / 2 + 1]) / 2
  }
  $4 != "fail" { k = $2 SUBSEP $3; q[k] = q[k] " " $4; l50[k] = l50[k] " " $5; l99[k] = l99[k] " " $6; c[k] = c[k] " " $7
                 v[$1, $2, $3] = $4; if (!($2 in seen)) { seen[$2] = 1; order[++ns] = $2 } ; rounds[$1] = 1 }
  $4 == "fail" { failed[$2 SUBSEP $3]++; if (!($2 in seen)) { seen[$2] = 1; order[++ns] = $2 } }
  END {
    np = split(pairs, P, ",")
    for (s = 1; s <= ns; s++) {
      sc = order[s]
      row = "| " sc
      for (p = 1; p <= np; p++) {
        k = sc SUBSEP P[p]
        if (q[k] == "") { row = row " | failed | "; continue }
        row = row sprintf(" | %d | %.0f / %.0f", med(q[k]), med(l50[k]), med(l99[k]))
        if (failed[k]) row = row sprintf(" (%d failed)", failed[k])
      }
      ratios = ""; wins = 0; n = 0
      for (r in rounds) if (v[r, sc, first] > 0 && v[r, sc, last] > 0) { n++; ratios = ratios " " v[r, sc, first] / v[r, sc, last]; if (v[r, sc, first] > v[r, sc, last]) wins++ }
      row = row (n ? sprintf(" | %.2f | %d of %d |", med(ratios), wins, n) : " | | |")
      print row
    }
  }' "${tsv}")
rm -f "${tsv}"

header="| Scenario"
sep="| ---"
for pair in "${pair_list[@]}"; do header+=" | $(label "$pair"): QPS | p50 / p99 µs"; sep+=" | --- | ---"; done
header+=" | $(label "$first") / $(label "$last") QPS (paired median) | rounds $(label "$first") faster |"
sep+=" | --- | --- |"
section=$(
  echo "<!-- qps:start -->"
  echo "## gRPC benchmark scenarios (C++'s qps driver)"
  echo
  echo "Written by \`benches/qps/run.sh\` on $(date -u '+%Y-%m-%d %H:%M UTC'), commit \`$(git rev-parse --short HEAD 2>/dev/null || echo unknown)\`."
  echo "gRPC C++ ${GRPC_CPP_VERSION}'s \`qps_json_driver\` runs each scenario of \`benches/qps/scenarios.json\` with"
  echo "grpc-compio's worker (\`qps-worker\`) and with C++'s own \`qps_worker\` as the baseline, server and"
  echo "client on one machine ($(nproc) CPUs, $(uname -m)) over loopback. ${rounds} rounds, each running every"
  echo "scenario once per side with the order alternating, so load on the shared machine hits both alike;"
  echo "the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker"
  echo "runs in Docker (host network) and both share the machine with other work, which may weigh more on"
  echo "C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before"
  echo "quoting the ratios. Load average when the run ended: $(cut -d ' ' -f 1-3 /proc/loadavg)."
  echo
  echo "${header}"
  echo "${sep}"
  echo "${summary}"
  echo "<!-- qps:end -->"
)
if [[ -f "${out}" ]] && grep -q '<!-- qps:start -->' "${out}"; then
  awk -v section="${section}" '
    /<!-- qps:start -->/ { print section; skip = 1; next }
    /<!-- qps:end -->/ { skip = 0; next }
    !skip { print }' "${out}" >"${out}.new" && mv "${out}.new" "${out}"
else
  { [[ -f "${out}" ]] && cat "${out}" && echo; echo "${section}"; } >"${out}.new" && mv "${out}.new" "${out}"
fi
echo "${section}"
