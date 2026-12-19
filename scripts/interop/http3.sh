#!/usr/bin/env bash
# HTTP/3 interop (gRFC G2) with grpc-dotnet, the official implementation that
# speaks gRPC over HTTP/3: gRPC's interop cases over HTTP/3 and TLS, with
# grpc-dotnet's client against grpc-compio's server and grpc-compio's client
# against grpc-dotnet's server (Kestrel). grpc-dotnet against itself runs
# first, to check the harness.
#
#   scripts/interop/http3.sh [--base-port PORT] [--timeout SECONDS]
#
# Needs build-dotnet.sh (the image, its wrappers and the test certificates)
# and grpc-compio's interop binaries. Run by validate.sh when its phases
# include 0.2.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10600
timeout_s=120
while (($#)); do
  case "$1" in
    --base-port) port="$2"; shift 2 ;;
    -t|--timeout) timeout_s="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

DOTNET_CLIENT="${INTEROP_BIN}/dotnet-interop-client"
DOTNET_SERVER="${INTEROP_BIN}/dotnet-interop-server"
certs="${INTEROP_CACHE}/certs"
for need in "${DOTNET_CLIENT}" "${DOTNET_SERVER}" "${COMPIO_INTEROP_CLIENT}" "${COMPIO_INTEROP_SERVER}" "${certs}/ca.pem"; do
  [[ -e "${need}" ]] || die "${need} is missing: run build-dotnet.sh and build grpc-compio's interop binaries"
done

# The cases both sides implement over HTTP/3: gRPC's 0.1 cases, without the
# soak cases (long), max_concurrent_streams_connection_scaling (an HTTP/2
# setting), and the ones that need credentials or a cache.
CASES="empty_unary,large_unary,client_streaming,server_streaming,ping_pong,empty_stream,custom_metadata,status_code_and_message,special_status_message,unimplemented_method,unimplemented_service,cancel_after_begin,cancel_after_first_response,timeout_on_sleeping_server"

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
rows=()
failed=0
server_pid=""
container=""
stop_server() {
  [[ -n "${server_pid}" ]] && { kill "${server_pid}" 2>/dev/null; wait "${server_pid}" 2>/dev/null; server_pid=""; }
  [[ -n "${container}" ]] && { docker rm -f "${container}" >/dev/null 2>&1; container=""; }
}
trap stop_server EXIT

# Waits until the server's TCP (HTTP/2) port answers: both sides open the
# UDP (HTTP/3) port on the same number before it.
wait_port() {
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.5
  done
  return 1
}

# Known client-side failures, by client: they run, report XFAIL and don't
# fail the run. grpc-dotnet's client over HTTP/3 reports a call it cancels
# before sending as INTERNAL ("Error starting gRPC call ...
# TaskCanceledException"), not CANCELLED, against its own server as well.
declare -A KNOWN_FAIL=(
  [dotnet]="cancel_after_begin"
  [compio]=""
)

pair() { # client-name server-name port client-command...
  local c="$1" s="$2" p="$3"
  shift 3
  local out="${logs}/http3-${c}-to-${s}.txt"
  "$(dirname "$0")/run.sh" -s "localhost:${p}" -c "${CASES}" -t "${timeout_s}" -n "${c} client over HTTP/3" \
    -k "${KNOWN_FAIL[$c]}" \
    -- "$@" | tee "${out}"
  local rc=${PIPESTATUS[0]}
  ((rc)) && failed=1
  local summary failed_cases
  summary="$(sed -n 's/^== .* -> [^ ]*: //p' "${out}" | tail -n 1)"
  failed_cases="$(awk '$1 == "FAIL" {print $2}' "${out}" | paste -sd' ' -)"
  rows+=("| ${c} | ${s} | ${summary} | ${failed_cases} |")
}

dotnet_client=("${DOTNET_CLIENT}" --use_tls=true --use_http3=true)
compio_client=("${COMPIO_INTEROP_CLIENT}" --use_tls=true --use_test_ca=true
  --server_host_override=foo.test.google.fr --test_certs_dir="${certs}" --use_http3=true)

# grpc-dotnet's server: HTTP/2 on TCP and HTTP/3 on UDP, same port number.
port=$((port + 1))
container="grpc-compio-interop-dotnet-$$-${port}"
INTEROP_CONTAINER_NAME="${container}" "${DOTNET_SERVER}" --port="${port}" --port_http3="${port}" --use_tls=true \
  >"${logs}/http3-server-dotnet.log" 2>&1 &
server_pid=$!
if wait_port "${port}"; then
  pair dotnet dotnet "${port}" "${dotnet_client[@]}"
  pair compio dotnet "${port}" "${compio_client[@]}"
else
  log "grpc-dotnet's server did not start; see ${logs}/http3-server-dotnet.log"
  failed=1
fi
stop_server

# grpc-compio's server, the same way.
port=$((port + 1))
"${COMPIO_INTEROP_SERVER}" --port="${port}" --port_http3="${port}" --use_tls=true --test_certs_dir="${certs}" \
  >"${logs}/http3-server-compio.log" 2>&1 &
server_pid=$!
if wait_port "${port}"; then
  pair dotnet compio "${port}" "${dotnet_client[@]}"
else
  log "grpc-compio's server did not start; see ${logs}/http3-server-compio.log"
  failed=1
fi
stop_server

printf '| Client | Server | Result over HTTP/3 | Failed cases |\n| --- | --- | --- | --- |\n'
printf '%s\n' "${rows[@]}"
if ((failed)); then
  echo "HTTP/3 interop: FAILED"
  exit 1
fi
echo "HTTP/3 interop: all passed"
