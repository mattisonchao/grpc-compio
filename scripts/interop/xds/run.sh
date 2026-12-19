#!/usr/bin/env bash
# xDS interop cases: xDS clients routed by grpc-compio's control plane.
#
#   scripts/interop/xds/run.sh [--base-port PORT] [CASE...]
#
# Cases are <client>-to-<backends>-<scenario>, client and backends each go
# (grpc-go's xDS interop client and server) or compio (ours); all by default:
#   go-to-go-round-robin       checks the control plane with Go alone
#   go-to-compio-{round-robin,weighted,header-route,fault}
#   compio-to-go-{round-robin,weighted,header-route,fault}
# Scenarios: round robin over 2 backends, weighted clusters 1:3, a route by
# header, and fault injection (abort with UNAVAILABLE).
#
# Build first: scripts/interop/xds/build.sh. Logs: $INTEROP_CACHE/logs/xds.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

BASE_PORT=19100
CASES=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-port) BASE_PORT="$2"; shift 2 ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    *) CASES+=("$1"); shift ;;
  esac
done
ALL_CASES=(go-to-go-round-robin go-to-compio-round-robin go-to-compio-weighted
  go-to-compio-header-route go-to-compio-fault
  compio-to-go-round-robin compio-to-go-weighted compio-to-go-header-route compio-to-go-fault)
[[ ${#CASES[@]} -gt 0 ]] || CASES=("${ALL_CASES[@]}")

GO_XDS_CLIENT="${INTEROP_BIN}/go-xds-client"
GO_XDS_SERVER="${INTEROP_BIN}/go-xds-server"
for b in "${GO_XDS_CLIENT}" "${GO_XDS_SERVER}" "${XDS_INTEROP}"; do
  [[ -x "${b}" ]] || die "missing ${b}; run scripts/interop/xds/build.sh"
done

WORK="$(mktemp -d)"
trap 'xds_stop_all; rm -rf "${WORK}"' EXIT

# Each case gets its own block of ports (set_ports), so a port still in
# TIME_WAIT from the previous case is never reused.
set_ports() {
  CP_PORT=$((BASE_PORT + 10 * $1))
  B1=$((CP_PORT + 1))
  B2=$((CP_PORT + 2))
  STATS=$((CP_PORT + 3))
  TWO_CLUSTERS="\"clusters\": [{\"name\": \"a\"}, {\"name\": \"b\"}],
  \"endpoints\": [{\"name\": \"a\", \"addresses\": [\"127.0.0.1:${B1}\"]},
                {\"name\": \"b\", \"addresses\": [\"127.0.0.1:${B2}\"]}]"
  ONE_CLUSTER="\"clusters\": [{\"name\": \"c\"}],
  \"endpoints\": [{\"name\": \"c\", \"addresses\": [\"127.0.0.1:${B1}\", \"127.0.0.1:${B2}\"]}]"
}
NUM_RPCS=200

# scenario <file> <routes-json> <clusters/endpoints-json> [listener-extra]
scenario() {
  local file="$1" routes="$2" rest="$3" extra="${4:-}"
  cat >"${file}" <<JSON
{
  "listeners": [{"name": "svc", "route_config": "rc"${extra}}],
  "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": ${routes}}]}],
  ${rest}
}
JSON
}


go_backends() {
  xds_spawn go-backend-1 "${GO_XDS_SERVER}" --port "${B1}" --server_id go-1 --host_name_override go-1
  xds_spawn go-backend-2 "${GO_XDS_SERVER}" --port "${B2}" --server_id go-2 --host_name_override go-2
  xds_wait_port "${B1}"; xds_wait_port "${B2}"
}

compio_backends() {
  xds_spawn compio-backend-1 "${XDS_INTEROP}" backend --port "${B1}" --hostname compio-1
  xds_spawn compio-backend-2 "${XDS_INTEROP}" backend --port "${B2}" --hostname compio-2
  xds_wait_port "${B1}"; xds_wait_port "${B2}"
}

# start_client <go|compio> [extra flags]: an xDS client on xds:///svc.
start_client() {
  local kind="$1"; shift
  xds_bootstrap "${WORK}/bootstrap.json" "${CP_PORT}"
  if [[ "${kind}" == go ]]; then
    GRPC_XDS_BOOTSTRAP="${WORK}/bootstrap.json" xds_spawn go-client "${GO_XDS_CLIENT}" \
      --server=xds:///svc --stats_port="${STATS}" --qps=100 --rpc=UnaryCall "$@"
  else
    GRPC_XDS_BOOTSTRAP="${WORK}/bootstrap.json" xds_spawn compio-client "${XDS_INTEROP}" client \
      --server=xds:///svc --stats_port="${STATS}" --qps=100 --rpc=UnaryCall "$@"
  fi
  xds_wait_port "${STATS}"
}

# Cases are <client>-to-<backends>-<scenario>.
run_case() {
  local c="$1" out acc client backends scenario_name h
  client="${c%%-to-*}"
  local rest="${c#*-to-}"
  backends="${rest%%-*}"
  scenario_name="${rest#*-}"
  [[ "${client}" == go || "${client}" == compio ]] || die "unknown case ${c}"
  start_backends() {
    if [[ "${backends}" == go ]]; then go_backends; else compio_backends; fi
  }
  h="${backends}"
  case "${scenario_name}" in
    round-robin)
      scenario "${WORK}/s.json" '[{"prefix": "/", "cluster": "c"}]' "${ONE_CLUSTER}"
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}"
      out="$(peers)" || return 1
      expect_spread "${out}" $((NUM_RPCS / 4)) "${h}-1" "${h}-2"
      ;;
    weighted)
      scenario "${WORK}/s.json" '[{"prefix": "/", "weighted_clusters": {"a": 1, "b": 3}}]' "${TWO_CLUSTERS}"
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}"
      out="$(peers)" || return 1
      expect_spread "${out}" 20 "${h}-1" "${h}-2" || return 1
      local b; b="$(count_of "${h}-2" "${out}")"
      (( b >= NUM_RPCS * 60 / 100 && b <= NUM_RPCS * 90 / 100 )) \
        || { echo "  ${h}-2 (weight 3 of 4) got ${b} of ${NUM_RPCS}"; return 1; }
      ;;
    header-route)
      scenario "${WORK}/s.json" \
        '[{"prefix": "/", "headers": [{"name": "x-route", "exact": "a"}], "cluster": "a"},
          {"prefix": "/", "cluster": "b"}]' "${TWO_CLUSTERS}"
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}" --metadata=UnaryCall:x-route:a
      out="$(peers)" || return 1
      expect_spread "${out}" "${NUM_RPCS}" "${h}-1"
      ;;
    fault)
      scenario "${WORK}/s.json" '[{"prefix": "/", "cluster": "c"}]' "${ONE_CLUSTER}" \
        ', "fault": {"abort": {"grpc_status": 14, "percent": 100}}'
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}"
      sleep 2
      acc="$("${XDS_INTEROP}" stats --server "127.0.0.1:${STATS}" --accumulated)" || return 1
      local aborted ok
      aborted="$(awk '$1 == "UNARY_CALL" && $2 == 14 {print $3}' <<<"${acc}")"
      ok="$(awk '$1 == "UNARY_CALL" && $2 == 0 {print $3}' <<<"${acc}")"
      (( ${aborted:-0} > 0 && ${ok:-0} == 0 )) \
        || { echo "  want only UNAVAILABLE results, got:"; echo "${acc}" | sed 's/^/  /'; return 1; }
      ;;
    *) die "unknown case ${c}" ;;
  esac
}
# peers: the client's next NUM_RPCS calls, as "peer count" lines.
peers() {
  "${XDS_INTEROP}" stats --server "127.0.0.1:${STATS}" --num-rpcs "${NUM_RPCS}" --timeout-sec 30
}

count_of() { awk -v p="$1" '$1 == p {print $2}' <<<"$2" | head -1; }

# Checks: every listed peer got at least <min> calls, and nobody else did.
expect_spread() {
  local out="$1" min="$2"; shift 2
  local p n total=0
  for p in "$@"; do
    n="$(count_of "${p}" "${out}")"; n="${n:-0}"
    (( n >= min )) || { echo "  ${p} got ${n} calls, want >= ${min}"; return 1; }
    total=$((total + n))
  done
  (( total == NUM_RPCS )) || { echo "  ${total} of ${NUM_RPCS} calls went to the expected peers"; echo "${out}" | sed 's/^/  /'; return 1; }
}


pass=0 fail=0 pending=0 i=0
for c in "${CASES[@]}"; do
  set_ports "$i"; i=$((i + 1))
  run_case "${c}"; rc=$?
  xds_stop_all
  case "${rc}" in
    0) echo "PASS    ${c}"; pass=$((pass + 1)) ;;
    2) echo "PENDING ${c} (needs the channel to use the xDS config selector)"; pending=$((pending + 1)) ;;
    *) echo "FAIL    ${c} (logs: ${XDS_LOG_DIR})"; fail=$((fail + 1)) ;;
  esac
done
echo "xds interop: ${pass} passed, ${fail} failed, ${pending} pending"
(( fail == 0 ))
