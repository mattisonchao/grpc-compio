#!/usr/bin/env bash
# Server-side xDS interop cases (gRFC A36): grpc-go's xDS client calls a
# grpc-compio xDS server, both configured by grpc-compio's control plane.
#
#   scripts/interop/xds/run-server.sh [--base-port PORT] [CASE...]
#
# Cases (all by default):
#   go-to-compio-server-inline   server listener with inline routes
#   go-to-compio-server-rds      server listener whose routes come over RDS
#   go-to-compio-server-rbac-allow  RBAC ALLOW of UnaryCall: calls succeed
#   go-to-compio-server-rbac-deny   RBAC DENY of UnaryCall: PERMISSION_DENIED
#   go-to-compio-server-tls      xDS credentials on both sides (gRFC A29):
#                                mTLS from the listener's and cluster's
#                                certificate providers
#
# Build first: scripts/interop/xds/build.sh. Logs: $INTEROP_CACHE/logs/xds.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

BASE_PORT=19300
CASES=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-port) BASE_PORT="$2"; shift 2 ;;
    -h|--help) sed -n '2,17p' "$0"; exit 0 ;;
    *) CASES+=("$1"); shift ;;
  esac
done
ALL_CASES=(go-to-compio-server-inline go-to-compio-server-rds
  go-to-compio-server-rbac-allow go-to-compio-server-rbac-deny
  go-to-compio-server-tls)
[[ ${#CASES[@]} -gt 0 ]] || CASES=("${ALL_CASES[@]}")

GO_XDS_CLIENT="${INTEROP_BIN}/go-xds-client"
for b in "${GO_XDS_CLIENT}" "${XDS_INTEROP}"; do
  [[ -x "${b}" ]] || die "missing ${b}; run scripts/interop/xds/build.sh"
done

WORK="$(mktemp -d)"
trap 'xds_stop_all; rm -rf "${WORK}"' EXIT
"${XDS_INTEROP}" certs --dir "${WORK}/certs" || die "cannot write certificates"
NUM_RPCS=100
UNARY='/grpc.testing.TestService/UnaryCall'

set_ports() {
  CP_PORT=$((BASE_PORT + 10 * $1))
  SERVER=$((CP_PORT + 1))
  STATS=$((CP_PORT + 2))
}

# The bootstrap of both sides: lib.sh's, plus the "certs" provider.
bootstrap() {
  local file="${WORK}/bootstrap.json"
  xds_bootstrap "${file}.base" "${CP_PORT}"
  sed '$d' "${file}.base" >"${file}"
  cat >>"${file}" <<JSON
  ,"certificate_providers": {"certs": {"plugin_name": "file_watcher", "config": {
    "certificate_file": "${WORK}/certs/cert.pem",
    "private_key_file": "${WORK}/certs/key.pem",
    "ca_certificate_file": "${WORK}/certs/ca.pem",
    "refresh_interval": "600s"}}}
}
JSON
  BOOTSTRAP="${file}"
}

# scenario <server-listener-json> [cluster-extra] [more-top-level-json]:
# the client's listener svc -> cluster c -> the grpc-compio server, and the
# server's listener on 0.0.0.0:$SERVER.
scenario() {
  local server="$1" cluster="${2:-}" more="${3:-}"
  cat >"${WORK}/s.json" <<JSON
{
  "listeners": [{"name": "svc", "route_config": "rc"}],
  "route_configs": [
    {"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": [{"prefix": "/", "cluster": "c"}]}]}
    ${more}
  ],
  "clusters": [{"name": "c"${cluster}}],
  "endpoints": [{"name": "c", "addresses": ["127.0.0.1:${SERVER}"]}],
  "server_listeners": [{"address": "0.0.0.0:${SERVER}"${server}}]
}
JSON
  xds_control_plane_start "${WORK}/s.json" "${CP_PORT}"
}

# compio_server [--xds-creds]: waits until it serves its listener.
compio_server() {
  bootstrap
  GRPC_XDS_BOOTSTRAP="${BOOTSTRAP}" xds_spawn compio-xds-server "${XDS_INTEROP}" xds-server \
    --port "${SERVER}" --hostname compio-xds "$@"
  local i
  for i in $(seq 1 200); do
    grep -q ': Serving$' "${XDS_LOG_DIR}/compio-xds-server.log" 2>/dev/null && return 0
    sleep 0.1
  done
  echo "  the server never served:"; sed 's/^/  /' "${XDS_LOG_DIR}/compio-xds-server.log"
  return 1
}

go_client() {
  GRPC_XDS_BOOTSTRAP="${BOOTSTRAP}" xds_spawn go-client "${GO_XDS_CLIENT}" \
    --server=xds:///svc --stats_port="${STATS}" --qps=100 --rpc=UnaryCall "$@"
  xds_wait_port "${STATS}"
}

# expect_all_served: the client's next NUM_RPCS calls all reached the server.
expect_all_served() {
  local out n
  out="$("${XDS_INTEROP}" stats --server "127.0.0.1:${STATS}" --num-rpcs "${NUM_RPCS}" --timeout-sec 30)" || return 1
  n="$(awk '$1 == "compio-xds" {print $2}' <<<"${out}")"
  (( ${n:-0} == NUM_RPCS )) || { echo "  ${n:-0} of ${NUM_RPCS} calls served:"; echo "${out}" | sed 's/^/  /'; return 1; }
}

# expect_only_status <code>: every UnaryCall so far ended with <code>.
expect_only_status() {
  local acc want="$1" got other
  sleep 2
  acc="$("${XDS_INTEROP}" stats --server "127.0.0.1:${STATS}" --accumulated)" || return 1
  got="$(awk -v s="${want}" '$1 == "UNARY_CALL" && $2 == s {print $3}' <<<"${acc}")"
  other="$(awk -v s="${want}" '$1 == "UNARY_CALL" && $2 != s {n += $3} END {print n + 0}' <<<"${acc}")"
  (( ${got:-0} > 0 && other == 0 )) \
    || { echo "  want only status ${want}, got:"; echo "${acc}" | sed 's/^/  /'; return 1; }
}

INLINE=', "routes": [{"prefix": "/", "non_forwarding": true}]'

run_case() {
  case "$1" in
    go-to-compio-server-inline)
      scenario "${INLINE}"
      compio_server || return 1; go_client
      expect_all_served
      ;;
    go-to-compio-server-rds)
      scenario ', "route_config": "server-rc"' '' \
        ', {"name": "server-rc", "virtual_hosts": [{"domains": ["*"], "routes": [{"prefix": "/", "non_forwarding": true}]}]}'
      compio_server || return 1; go_client
      expect_all_served
      ;;
    go-to-compio-server-rbac-allow)
      scenario "${INLINE}"', "rbac": {"action": "ALLOW", "paths": ["'"${UNARY}"'"]}'
      compio_server || return 1; go_client
      expect_all_served
      ;;
    go-to-compio-server-rbac-deny)
      scenario "${INLINE}"', "rbac": {"action": "DENY", "paths": ["'"${UNARY}"'"]}'
      compio_server || return 1; go_client
      expect_only_status 7
      ;;
    go-to-compio-server-tls)
      scenario "${INLINE}"', "tls": {"identity": "certs", "roots": "certs", "require_client_certificate": true}' \
        ', "tls": {"identity": "certs", "roots": "certs", "san": ["spiffe://grpc-compio/interop"]}'
      compio_server --xds-creds || return 1; go_client --secure_mode=true
      expect_all_served
      ;;
    *) die "unknown case $1" ;;
  esac
}

pass=0 fail=0 i=0
for c in "${CASES[@]}"; do
  set_ports "$i"; i=$((i + 1))
  run_case "${c}"; rc=$?
  xds_stop_all
  if (( rc == 0 )); then echo "PASS    ${c}"; pass=$((pass + 1))
  else echo "FAIL    ${c} (logs: ${XDS_LOG_DIR})"; fail=$((fail + 1)); fi
done
echo "xds server interop: ${pass} passed, ${fail} failed"
(( fail == 0 ))
