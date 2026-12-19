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
#   go-to-go-tls, compio-to-go-tls   xDS credentials (gRFC A29): mTLS from the
#                              cluster and the Go servers' listeners
#   go-to-go-lrs, compio-to-go-lrs   load reports (LRS) to the control plane
#                              add up to the calls made
#   go-to-go-csds, compio-to-go-csds  the client's CSDS dump has every
#                              resource it uses, ACKED
#   compio-to-go-session       stateful session cookies keep calls on one
#                              backend (grpc-go's client has no A55)
#   compio-to-go-rls           a route lookup (RLS) plugin route: our
#                              fake RLS server picks the cluster by header
#                              (grpc-go's xDS interop client doesn't link
#                              its RLS policy, so there is no Go control)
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
    -h|--help) sed -n '2,26p' "$0"; exit 0 ;;
    *) CASES+=("$1"); shift ;;
  esac
done
ALL_CASES=(go-to-go-round-robin go-to-compio-round-robin go-to-compio-weighted
  go-to-compio-header-route go-to-compio-fault
  compio-to-go-round-robin compio-to-go-weighted compio-to-go-header-route compio-to-go-fault
  go-to-go-tls compio-to-go-tls go-to-go-lrs compio-to-go-lrs go-to-go-csds compio-to-go-csds
  compio-to-go-session compio-to-go-rls)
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
  if [[ -n "${CERTS:-}" ]]; then
    xds_bootstrap_certs "${WORK}/bootstrap.json" "${CP_PORT}" "${CERTS}"
  else
    xds_bootstrap "${WORK}/bootstrap.json" "${CP_PORT}"
  fi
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
    tls)
      # xDS credentials on both sides (gRFC A29): the client's cluster and
      # the Go servers' listeners carry mTLS from the "certs" provider.
      [[ "${backends}" == go ]] || die "the tls cases use go backends"
      CERTS="${WORK}/certs"
      xds_certs "${CERTS}"
      local upstream='"tls": {"identity": "certs", "roots": "certs", "san": ["spiffe://grpc-compio/interop"]}'
      local downstream='"routes": [{"prefix": "/", "non_forwarding": true}],
        "tls": {"identity": "certs", "roots": "certs", "require_client_certificate": true}'
      cat >"${WORK}/s.json" <<JSON
{
  "listeners": [{"name": "svc", "route_config": "rc"}],
  "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": [{"prefix": "/", "cluster": "c"}]}]}],
  "clusters": [{"name": "c", ${upstream}}],
  "endpoints": [{"name": "c", "addresses": ["127.0.0.1:${B1}", "127.0.0.1:${B2}"]}],
  "server_listeners": [{"address": "0.0.0.0:${B1}", ${downstream}},
                       {"address": "0.0.0.0:${B2}", ${downstream}}]
}
JSON
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      xds_bootstrap_certs "${WORK}/bootstrap-servers.json" "${CP_PORT}" "${CERTS}"
      local i b
      for i in 1 2; do
        b="B${i}"
        GRPC_XDS_BOOTSTRAP="${WORK}/bootstrap-servers.json" xds_spawn "go-backend-${i}" \
          "${GO_XDS_SERVER}" --port "${!b}" --maintenance_port $((STATS + i)) --secure_mode=true \
          --server_id "go-${i}" --host_name_override "go-${i}"
      done
      xds_wait_port "${B1}"; xds_wait_port "${B2}"
      start_client "${client}" --secure_mode=true
      # The servers listen before their listener resource makes them
      # serve: the first calls may fail, so look again a few times.
      local try
      for try in 1 2 3; do
        out="$(peers)" || return 1
        expect_spread "${out}" $((NUM_RPCS / 4)) go-1 go-2 >/dev/null && return 0
        sleep 1
      done
      expect_spread "${out}" $((NUM_RPCS / 4)) go-1 go-2
      ;;
    lrs)
      # Load reporting (LRS): cluster c reports to the control plane, which
      # logs each report; the reports must add up to the calls made.
      scenario "${WORK}/s.json" '[{"prefix": "/", "cluster": "c"}]' \
        "\"clusters\": [{\"name\": \"c\", \"lrs\": true}],
  \"endpoints\": [{\"name\": \"c\", \"addresses\": [\"127.0.0.1:${B1}\", \"127.0.0.1:${B2}\"]}]"
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}"
      out="$(peers)" || return 1
      expect_spread "${out}" $((NUM_RPCS / 4)) "${h}-1" "${h}-2" || return 1
      # Reports come every second: wait for the ones covering those calls.
      sleep 3
      local log="${XDS_LOG_DIR}/control-plane-${CP_PORT}.log" ok failed
      ok="$(awk '$1 == "lrs" && $2 == "cluster=c" {sub("succeeded=", "", $3); n += $3} END {print n + 0}' "${log}")"
      failed="$(awk '$1 == "lrs" && $2 == "cluster=c" {sub("failed=", "", $4); n += $4} END {print n + 0}' "${log}")"
      (( ok >= NUM_RPCS && failed == 0 )) \
        || { echo "  LRS reported ${ok} succeeded and ${failed} failed calls, want >= ${NUM_RPCS} and 0"; grep '^lrs' "${log}" | tail -5 | sed 's/^/  /'; return 1; }
      ;;
    csds)
      # CSDS (gRFC A40): the client's admin port dumps the resources it
      # uses, each ACKED.
      scenario "${WORK}/s.json" '[{"prefix": "/", "cluster": "c"}]' "${ONE_CLUSTER}"
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}"
      out="$(peers)" || return 1
      expect_spread "${out}" $((NUM_RPCS / 4)) "${h}-1" "${h}-2" || return 1
      local dump want
      dump="$("${XDS_INTEROP}" csds --server "127.0.0.1:${STATS}")" || return 1
      for want in "Listener svc ACKED" "RouteConfiguration rc ACKED" "Cluster c ACKED" \
        "ClusterLoadAssignment c ACKED"; do
        awk '{print $1, $2, $3}' <<<"${dump}" | grep -qx "${want}" \
          || { echo "  no \"${want}\" in the CSDS dump:"; echo "${dump}" | sed 's/^/  /'; return 1; }
      done
      ;;
    session)
      # Stateful session affinity (gRFC A55, A60): with a cookie filter on
      # the listener, a client that sends back the cookie it was given
      # stays on one backend, though the cluster round-robins.
      [[ "${client}" == compio ]] || die "only grpc-compio's xDS client keeps cookies"
      scenario "${WORK}/s.json" '[{"prefix": "/", "cluster": "c"}]' "${ONE_CLUSTER}" \
        ', "session": {"name": "grpc-session", "path": "/", "ttl_sec": 300}'
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends; start_client "${client}" --cookies
      out="$(peers)" || return 1
      local one=0 p
      for p in "${h}-1" "${h}-2"; do
        [[ "$(count_of "${p}" "${out}")" == "${NUM_RPCS}" ]] && one=1
      done
      (( one )) || { echo "  calls with the session cookie spread:"; echo "${out}" | sed 's/^/  /'; return 1; }
      ;;
    rls)
      # Route lookup (RLS, gRFC A28 and A37): the only route goes to an RLS
      # cluster specifier plugin; our fake RLS server answers each lookup
      # with the cluster named by its "tenant" key (from x-tenant), so calls
      # with x-tenant: b all reach cluster b's backend.
      local rls_port=$((CP_PORT + 6))
      xds_spawn "rls-${rls_port}" "${XDS_INTEROP}" rls-server --port "${rls_port}" --key tenant --default a
      xds_wait_port "${rls_port}"
      cat >"${WORK}/s.json" <<JSON
{
  "listeners": [{"name": "svc", "route_config": "rc"}],
  "route_configs": [{"name": "rc",
    "rls": [{"name": "rls", "lookup_service": "127.0.0.1:${rls_port}", "key": "tenant", "header": "x-tenant"}],
    "virtual_hosts": [{"domains": ["*"], "routes": [{"prefix": "/", "cluster_specifier_plugin": "rls"}]}]}],
  ${TWO_CLUSTERS}
}
JSON
      xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
      start_backends
      start_client "${client}" --metadata=UnaryCall:x-tenant:b
      out="$(peers)" || return 1
      expect_spread "${out}" "${NUM_RPCS}" "${h}-2" || return 1
      grep -q 'rls lookup tenant=Some("b") -> b' "${XDS_LOG_DIR}/rls-${rls_port}.log" \
        || { echo "  the RLS server saw no lookup for tenant b"; return 1; }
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
  CERTS=""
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
