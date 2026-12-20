#!/usr/bin/env bash
# HTTP/3 interop (gRFC G2): gRPC's interop cases over HTTP/3 and TLS, between
# grpc-compio and the implementations that speak gRPC over HTTP/3:
#
# - grpc-dotnet (Kestrel and MsQuic), the official one, from build-dotnet.sh;
# - connect-go over quic-go's HTTP/3 (interop/go/connect-h3), from
#   build-go.sh.
#
# Each peer runs against itself first, to check the harness, then against
# grpc-compio in both directions; with both peers built, they also run
# against each other.
#
#   scripts/interop/http3.sh [--peers dotnet,connect] [--base-port PORT] [--timeout SECONDS]
#
# --peers defaults to every peer that is built (at least one must be).
# Needs grpc-compio's interop binaries. Run by validate.sh when its phases
# include 0.2.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10600
timeout_s=120
peers=""
while (($#)); do
  case "$1" in
    --peers) peers="$2"; shift 2 ;;
    --base-port) port="$2"; shift 2 ;;
    -t|--timeout) timeout_s="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

DOTNET_CLIENT="${INTEROP_BIN}/dotnet-interop-client"
DOTNET_SERVER="${INTEROP_BIN}/dotnet-interop-server"
CONNECT="${INTEROP_BIN}/connect-h3"
# gRPC's test certificates (a CA, and server1 for *.test.google.fr):
# build-dotnet.sh copies grpc-dotnet's, and grpc-go's testdata has the same
# files (byte for byte at the pinned versions), so every side uses one copy.
dotnet_certs="${INTEROP_CACHE}/certs"
go_certs="${INTEROP_CACHE}/src/grpc-go-${GRPC_GO_VERSION}/testdata"
certs="${go_certs}"
[[ -e "${certs}/ca.pem" ]] || certs="${dotnet_certs}"
for need in "${COMPIO_INTEROP_CLIENT}" "${COMPIO_INTEROP_SERVER}"; do
  [[ -e "${need}" ]] || die "${need} is missing: build grpc-compio's interop binaries"
done
dotnet_built() { [[ -e "${DOTNET_CLIENT}" && -e "${DOTNET_SERVER}" ]]; }
connect_built() { [[ -x "${CONNECT}" && -e "${certs}/ca.pem" ]]; }
if [[ -z "${peers}" ]]; then
  dotnet_built && peers="dotnet"
  connect_built && peers="${peers:+${peers},}connect"
  [[ -n "${peers}" ]] || die "no HTTP/3 peer is built: run build-dotnet.sh or build-go.sh"
fi
has() { [[ ",${peers}," == *",$1,"* ]]; }
has dotnet && ! dotnet_built && die "grpc-dotnet is missing: run build-dotnet.sh"
has connect && ! connect_built && die "connect-h3 is missing: run build-go.sh"

# The cases every side implements over HTTP/3: gRPC's 0.1 cases, without the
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

# Waits until the server's TCP (HTTP/2) port answers: grpc-dotnet and
# grpc-compio open the UDP (HTTP/3) port on the same number before it.
wait_port() {
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.5
  done
  return 1
}

# connect-go's server listens on UDP alone: wait until a call succeeds.
wait_connect() {
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    "${CONNECT}" client --server_host=localhost --server_port="$1" --test_case=empty_unary \
      --test_certs_dir="$2" >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  return 1
}

# Known client-side failures, by client: they run, report XFAIL and don't
# fail the run. grpc-dotnet's client over HTTP/3 reports a call it cancels
# before sending as INTERNAL ("Error starting gRPC call ...
# TaskCanceledException"), not CANCELLED, against its own server as well.
#
# status_code_and_message with grpc-dotnet's client is a race against the
# servers that aren't Kestrel (grpc-compio on quinn, connect-go on quic-go):
# in the full-duplex half the server answers the first message with the
# error status and stops reading, which HTTP/3 allows (RFC 9114 4.1.2), and
# grpc-dotnet's client can report its own request write failing
# (HttpContentClientStreamWriter.WriteAsync) instead of the status it got.
# It failed against both on 2026-12-20 and passed against grpc-compio on
# main the same day; it never failed against Kestrel.
declare -A KNOWN_FAIL=(
  [dotnet]="cancel_after_begin,status_code_and_message"
  [compio]=""
  [connect]=""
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
connect_client=("${CONNECT}" client --use_tls=true --use_test_ca=true
  --server_host_override=foo.test.google.fr --test_certs_dir="${certs}" --use_http3=true)

server_failed() { # name log
  log "$1's server did not start; see $2"
  failed=1
}

# grpc-dotnet's server: HTTP/2 on TCP and HTTP/3 on UDP, same port number.
if has dotnet; then
  port=$((port + 1))
  container="grpc-compio-interop-dotnet-$$-${port}"
  INTEROP_CONTAINER_NAME="${container}" "${DOTNET_SERVER}" --port="${port}" --port_http3="${port}" --use_tls=true \
    >"${logs}/http3-server-dotnet.log" 2>&1 &
  server_pid=$!
  if wait_port "${port}"; then
    pair dotnet dotnet "${port}" "${dotnet_client[@]}"
    pair compio dotnet "${port}" "${compio_client[@]}"
    has connect && pair connect dotnet "${port}" "${connect_client[@]}"
  else
    server_failed grpc-dotnet "${logs}/http3-server-dotnet.log"
  fi
  stop_server
fi

# connect-go's server: HTTP/3 only.
if has connect; then
  port=$((port + 1))
  "${CONNECT}" server --port="${port}" --use_tls=true --test_certs_dir="${certs}" \
    >"${logs}/http3-server-connect.log" 2>&1 &
  server_pid=$!
  if wait_connect "${port}" "${certs}"; then
    pair connect connect "${port}" "${connect_client[@]}"
    pair compio connect "${port}" "${compio_client[@]}"
    has dotnet && pair dotnet connect "${port}" "${dotnet_client[@]}"
  else
    server_failed connect-go "${logs}/http3-server-connect.log"
  fi
  stop_server
fi

# grpc-compio's server, the same way as grpc-dotnet's.
port=$((port + 1))
"${COMPIO_INTEROP_SERVER}" --port="${port}" --port_http3="${port}" --use_tls=true --test_certs_dir="${certs}" \
  >"${logs}/http3-server-compio.log" 2>&1 &
server_pid=$!
if wait_port "${port}"; then
  has dotnet && pair dotnet compio "${port}" "${dotnet_client[@]}"
  # shellcheck disable=SC2046
  has connect && pair connect compio "${port}" "${connect_client[@]}"
else
  server_failed grpc-compio "${logs}/http3-server-compio.log"
fi
stop_server

printf '| Client | Server | Result over HTTP/3 | Failed cases |\n| --- | --- | --- | --- |\n'
printf '%s\n' "${rows[@]}"
if ((failed)); then
  echo "HTTP/3 interop: FAILED"
  exit 1
fi
echo "HTTP/3 interop: all passed"
