#!/usr/bin/env bash
# HTTP CONNECT proxy interop (0.3): clients reach grpc-go's interop server
# through our CONNECT proxy (interop/go/connect-proxy, built by build-go.sh),
# configured by the environment as gRPC's proxy support reads it.
#
#   scripts/interop/proxy.sh [--base-port PORT] [-r FILE]
#
# Cases:
#   compio   grpc_proxy=<proxy>, target localhost: the proxy must log the
#            client's CONNECT to localhost:<port>.
#   go       the control: grpc-go with HTTPS_PROXY=<proxy>. grpc-go never
#            proxies loopback targets, so it dials this machine's first
#            non-loopback address; skipped when there is none.
#
# Each case runs large_unary and then checks the proxy's log, so a client
# that ignored the proxy fails even though its call succeeded.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10800 report=""
while (($#)); do
  case "$1" in
    --base-port) port="$2"; shift 2 ;;
    -r|--report) report="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done
PROXY="${INTEROP_BIN}/go-connect-proxy"
GO_SERVER="${INTEROP_BIN}/go-interop-server"
GO_CLIENT="${INTEROP_BIN}/go-interop-client"
for b in "${PROXY}" "${GO_SERVER}" "${GO_CLIENT}" "${COMPIO_INTEROP_CLIENT}"; do
  [[ -x "${b}" ]] || die "missing ${b}; run build-go.sh and just interop-build"
done

server_port=$((port + 1)) proxy_port=$((port + 2))
logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
proxy_log="${logs}/proxy.log"
pids=()
stop_all() {
  local p
  for p in "${pids[@]}"; do kill "${p}" 2>/dev/null; wait "${p}" 2>/dev/null; done
}
trap stop_all EXIT
wait_port() {
  for _ in $(seq 1 100); do (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.1; done
  die "nothing listens on port $1"
}

"${GO_SERVER}" --port="${server_port}" >"${logs}/proxy-server.log" 2>&1 &
pids+=($!)
"${PROXY}" --listen="127.0.0.1:${proxy_port}" >"${proxy_log}" 2>&1 &
pids+=($!)
wait_port "${server_port}"
wait_port "${proxy_port}"

# Proxy settings in the environment must not leak into a case.
CLEAN_ENV=(env -u grpc_proxy -u GRPC_PROXY -u https_proxy -u HTTPS_PROXY -u http_proxy -u HTTP_PROXY
  -u no_grpc_proxy -u NO_GRPC_PROXY -u no_proxy -u NO_PROXY)

rows=() failures=0
record() { # client result detail
  rows+=("| $1 | $2 |")
  case "$2" in
    ok*|skipped*) echo "  PASS   $1: $2" ;;
    *) echo "  FAIL   $1: $2"; failures=$((failures + 1)) ;;
  esac
}

# run_case <client> <host> <command...>: the call succeeds and the proxy
# logged a tunnel to <host>:<server_port>.
run_case() {
  local name="$1" host="$2"; shift 2
  local out="${logs}/proxy-${name}.txt"
  if ! timeout 30 "$@" --server_host="${host}" --server_port="${server_port}" \
      --test_case=large_unary >"${out}" 2>&1; then
    record "${name}" "FAILED: the call failed (${out})"
    return
  fi
  if grep -qx "CONNECT ${host}:${server_port}" "${proxy_log}"; then
    record "${name}" "ok (tunneled to ${host}:${server_port})"
  else
    record "${name}" "FAILED: the call bypassed the proxy"
  fi
}

run_case compio localhost \
  "${CLEAN_ENV[@]}" grpc_proxy="http://127.0.0.1:${proxy_port}" "${COMPIO_INTEROP_CLIENT}"

ip="$(ip -4 -o route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p')"
if [[ -n "${ip}" ]]; then
  run_case go "${ip}" \
    "${CLEAN_ENV[@]}" HTTPS_PROXY="http://127.0.0.1:${proxy_port}" "${GO_CLIENT}"
else
  record go "skipped: no non-loopback address (grpc-go never proxies loopback)"
fi

table="$(printf '| Client | Result |\n| --- | --- |\n'; printf '%s\n' "${rows[@]}")"
echo "${table}"
[[ -n "${report}" ]] && echo "${table}" >"${report}"
((failures == 0)) || { echo "${failures} case(s) failed"; exit 1; }
echo "all proxy cases passed"
