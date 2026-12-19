#!/usr/bin/env bash
# Runs the interop matrix: every selected client against every selected
# server, through run.sh. The official implementations validate the harness
# itself; grpc-compio's own client and server join as the `compio`
# implementation once their binaries exist (COMPIO_INTEROP_* in lib.sh).
#
#   scripts/interop/validate.sh [options]
#
# Options:
#   -i, --impls LIST       implementations used as both clients and servers
#                          (default: every one whose binaries are built)
#       --clients LIST     clients only (overrides --impls for clients)
#       --servers LIST     servers only (overrides --impls for servers)
#   -p, --phase LIST       passed to run.sh (default 0.1,0.2: every shipped
#                          phase; 0.2 also runs introspect.sh and http3.sh)
#   -t, --timeout SECONDS  per-case timeout, passed to run.sh (default 120)
#       --base-port PORT   first server port (default 10100)
#   -r, --report FILE      also write a Markdown summary table to FILE
#
# Implementations: go, rust-tonic, rust-grpc, cpp, and compio (grpc-compio
# itself, from COMPIO_INTEROP_CLIENT and COMPIO_INTEROP_SERVER). Build the
# official ones first with build-go.sh, build-rust.sh and build-cpp.sh.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

ALL_IMPLS=(go rust-tonic rust-grpc cpp compio)

# Cases a client does not implement at its pinned version: it rejects the
# case name, or reports the case as "not implemented". They are skipped, not
# failed; see interop/README.md. per_call_creds is grpc-compio's
# own case, which the official clients don't have.
declare -A UNSUPPORTED=(
  [go]="cacheable_unary,max_concurrent_streams_connection_scaling,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming,oauth2_auth_token,per_call_creds"
  [rust-tonic]="cacheable_unary,rpc_soak,channel_soak,max_concurrent_streams_connection_scaling,cancel_after_begin,cancel_after_first_response,timeout_on_sleeping_server,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming,orca_per_rpc,orca_oob,per_call_creds"
  [rust-grpc]="cacheable_unary,rpc_soak,channel_soak,max_concurrent_streams_connection_scaling,cancel_after_begin,cancel_after_first_response,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming,orca_per_rpc,orca_oob,per_call_creds"
  [cpp]="cacheable_unary,per_call_creds"
  [compio]="cacheable_unary"
)
# Cases a server cannot serve at its pinned version. None of the official
# servers fills in the peer socket address (fill_peer_socket_address), which
# max_concurrent_streams_connection_scaling checks; grpc-compio's server must.
# Only the C++ server takes gzip requests and checks expect_compressed: the
# Go and grpc-rust servers answer a gzip request UNIMPLEMENTED ("decompressor
# is not installed") and accept an uncompressed message marked
# expect_compressed, where the case wants INVALID_ARGUMENT (gRPC C++'s client
# logs "probe failed" against them and passes without the compressed
# calls). The grpc-rust servers send no ORCA load reports.
declare -A SERVER_UNSUPPORTED=(
  [go]="max_concurrent_streams_connection_scaling,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming"
  [rust-tonic]="max_concurrent_streams_connection_scaling,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming,orca_per_rpc,orca_oob"
  [rust-grpc]="max_concurrent_streams_connection_scaling,client_compressed_unary,server_compressed_unary,client_compressed_streaming,server_compressed_streaming,orca_per_rpc,orca_oob"
  [cpp]="max_concurrent_streams_connection_scaling"
  [compio]=""
)
# Not applicable here, as in other implementations' CI: per_rpc_creds and
# the 0.7 cases need a Google service-account key, from which the client
# gets an OAuth token from Google, and per_rpc_creds needs TLS too. They
# run only where GCP credentials are. grpc-compio's own per_call_creds
# (phase 0.3) checks per-call credentials against any server instead.
NEEDS_CREDS="per_rpc_creds,compute_engine_creds,jwt_token_creds,oauth2_auth_token,google_default_credentials,compute_engine_channel_credentials"

# Known upstream failures, per "client>server" pair: they run, report XFAIL
# and do not fail the matrix. See interop/README.md for why each is here.
declare -A KNOWN_FAIL=(
)

# The C++ client's soak flags default to 0 (no time allowed), so the soak
# cases need them set, as gRPC's own run_interop_tests.py does.
CPP_SOAK_FLAGS="--soak_iterations=10 --soak_max_failures=0 --soak_per_iteration_max_acceptable_latency_ms=1000 --soak_overall_timeout_seconds=60"

client_cmd() {
  case "$1" in
    go) echo "${INTEROP_BIN}/go-interop-client" ;;
    rust-tonic) echo "${INTEROP_BIN}/rust-interop-client --codec=prost" ;;
    rust-grpc) echo "${INTEROP_BIN}/rust-interop-client --codec=protobuf" ;;
    cpp) echo "${INTEROP_BIN}/cpp-interop-client ${CPP_SOAK_FLAGS}" ;;
    compio) echo "${COMPIO_INTEROP_CLIENT}" ;;
    *) die "unknown implementation: $1" ;;
  esac
}
server_cmd() { # impl port
  case "$1" in
    go) echo "${INTEROP_BIN}/go-interop-server --port=$2" ;;
    rust-tonic) echo "${INTEROP_BIN}/rust-interop-server --port=$2 --codec=prost" ;;
    rust-grpc) echo "${INTEROP_BIN}/rust-interop-server --port=$2 --codec=protobuf" ;;
    cpp) echo "${INTEROP_BIN}/cpp-interop-server --port=$2" ;;
    compio) echo "${COMPIO_INTEROP_SERVER} --port=$2 --max_concurrent_streams=2" ;;
    *) die "unknown implementation: $1" ;;
  esac
}
built() {
  local client server
  read -r client _ <<<"$(client_cmd "$1")"
  read -r server _ <<<"$(server_cmd "$1" 0)"
  [[ -x "${client}" && -x "${server}" ]]
}

impls_csv="" clients_csv="" servers_csv="" phase=0.1,0.2 timeout_s=120 port=10100 report=""
while (($#)); do
  case "$1" in
    -i|--impls) impls_csv="$2"; shift 2 ;;
    --clients) clients_csv="$2"; shift 2 ;;
    --servers) servers_csv="$2"; shift 2 ;;
    -p|--phase) phase="$2"; shift 2 ;;
    -t|--timeout) timeout_s="$2"; shift 2 ;;
    --base-port) port="$2"; shift 2 ;;
    -r|--report) report="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

if [[ -z "${impls_csv}" ]]; then
  avail=()
  for i in "${ALL_IMPLS[@]}"; do
    if built "$i"; then avail+=("$i"); else log "skipping ${i}: not built"; fi
  done
  impls_csv="$(IFS=,; echo "${avail[*]}")"
fi
IFS=, read -r -a clients <<<"${clients_csv:-${impls_csv}}"
IFS=, read -r -a servers <<<"${servers_csv:-${impls_csv}}"
((${#clients[@]} && ${#servers[@]})) || die "no implementations to run; build some first"
for i in "${clients[@]}" "${servers[@]}"; do built "$i" || die "${i} is not built"; done

server_pid=""
container=""
stop_server() {
  if [[ -n "${server_pid}" ]]; then
    kill "${server_pid}" 2>/dev/null
    wait "${server_pid}" 2>/dev/null
    server_pid=""
  fi
  if [[ -n "${container}" ]]; then
    docker rm -f "${container}" >/dev/null 2>&1
    container=""
  fi
}
trap stop_server EXIT

wait_port() { # port seconds
  local deadline=$((SECONDS + $2))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    kill -0 "${server_pid}" 2>/dev/null || return 1
    sleep 0.2
  done
  return 1
}

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
rows=()
failed_pairs=()
for s in "${servers[@]}"; do
  port=$((port + 1))
  [[ "$s" == cpp ]] && container="grpc-compio-interop-server-$$-${port}"
  # shellcheck disable=SC2046
  INTEROP_CONTAINER_NAME="${container}" $(server_cmd "$s" "${port}") >"${logs}/server-${s}.log" 2>&1 &
  server_pid=$!
  if ! wait_port "${port}" 60; then
    log "server ${s} did not start on port ${port}; see ${logs}/server-${s}.log"
    tail -n 20 "${logs}/server-${s}.log" >&2
    stop_server
    for c in "${clients[@]}"; do rows+=("| ${c} | ${s} | server did not start | |"); failed_pairs+=("${c}>${s}"); done
    continue
  fi
  for c in "${clients[@]}"; do
    pair="${c}>${s}"
    skip="${UNSUPPORTED[$c]},${SERVER_UNSUPPORTED[$s]},${NEEDS_CREDS}"
    # shellcheck disable=SC2046
    "$(dirname "$0")/run.sh" -s "localhost:${port}" -p "${phase}" -t "${timeout_s}" \
      -n "${c} client" -x "${skip}" -k "${KNOWN_FAIL[$pair]:-}" \
      -- $(client_cmd "$c") | tee "${logs}/${c}-to-${s}.txt"
    rc=${PIPESTATUS[0]}
    summary="$(sed -n 's/^== .* -> [^ ]*: //p' "${logs}/${c}-to-${s}.txt" | tail -n 1)"
    failed_cases="$(awk '$1 == "FAIL" {print $2}' "${logs}/${c}-to-${s}.txt" | paste -sd' ' -)"
    ((rc)) && failed_pairs+=("${pair}")
    rows+=("| ${c} | ${s} | ${summary} | ${failed_cases} |")
    echo
  done
  stop_server
done

# Health and reflection, and HTTP/3 (0.2), run outside the case matrix: the
# official interop clients have no health or reflection cases, and only
# grpc-dotnet speaks gRPC over HTTP/3.
if [[ ",${phase}," == *",0.2,"* ]]; then
  echo
  "$(dirname "$0")/introspect.sh" --base-port $((port + 10)) | tee "${logs}/introspect.txt"
  ((PIPESTATUS[0])) && failed_pairs+=("health-and-reflection")
  echo
  # HTTP/3 with grpc-dotnet, when its image is built (build-dotnet.sh).
  if [[ -x "${INTEROP_BIN}/dotnet-interop-client" ]]; then
    "$(dirname "$0")/http3.sh" --base-port $((port + 20)) -t "${timeout_s}" | tee "${logs}/http3.txt"
    ((PIPESTATUS[0])) && failed_pairs+=("http3-dotnet")
    echo
  else
    log "skipping the HTTP/3 interop: run build-dotnet.sh"
  fi
fi

table="$(printf '| Client | Server | Result | Failed cases |\n| --- | --- | --- | --- |\n'; printf '%s\n' "${rows[@]}")"
echo "${table}"
[[ -n "${report}" ]] && echo "${table}" >"${report}"
if ((${#failed_pairs[@]})); then
  echo "FAILED pairs: ${failed_pairs[*]}"
  exit 1
fi
echo "all pairs passed"
