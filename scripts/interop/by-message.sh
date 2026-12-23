#!/usr/bin/env bash
# Routing by the request message with a stock client: grpc-go's interop
# client runs its test cases against interop-server --slots=N, which routes
# every call by its first request message (Route::ReadMessage), so each case
# goes through the read, a hand-off to another slot for most calls, and the
# handler reading the message as if nothing had happened. It then checks the
# server's log: calls ran on more than one slot, and some were handed off.
#
#   scripts/interop/by-message.sh [--slots N] [--port PORT]
#
# Needs build-go.sh (go-interop-client) and `just interop-build`.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

slots=4
port=10900
while (($#)); do
  case "$1" in
    --slots) slots="$2"; shift 2 ;;
    --port) port="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

CLIENT="${INTEROP_BIN}/go-interop-client"
[[ -x "${COMPIO_INTEROP_SERVER}" ]] || die "${COMPIO_INTEROP_SERVER} is missing: run just interop-build"
[[ -x "${CLIENT}" ]] || die "${CLIENT} is missing: run build-go.sh"
CASES="empty_unary large_unary client_streaming server_streaming ping_pong empty_stream
  custom_metadata status_code_and_message special_status_message unimplemented_method
  unimplemented_service cancel_after_begin cancel_after_first_response
  timeout_on_sleeping_server"
# (grpc-go's client has no compression cases; the server's own tests cover
# compressed messages read for a router.)

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
server_log="${logs}/by-message-server.log"
"${COMPIO_INTEROP_SERVER}" --port="${port}" --slots="${slots}" >"${server_log}" 2>&1 &
server=$!
trap 'kill "${server}" 2>/dev/null; wait "${server}" 2>/dev/null' EXIT
deadline=$((SECONDS + 30))
until (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; do
  ((SECONDS < deadline)) || die "the server did not start; see ${server_log}"
  sleep 0.2
done

failed=()
for c in ${CASES}; do
  if timeout --kill-after=10 60 "${CLIENT}" --server_port="${port}" --test_case="${c}" \
    >"${logs}/by-message-${c}.txt" 2>&1; then
    log "PASS ${c}"
  else
    log "FAIL ${c} (see ${logs}/by-message-${c}.txt)"
    failed+=("${c}")
  fi
done

ran_on=$(grep -o 'on slot [0-9]*' "${server_log}" | sort -u | wc -l)
handed=$(grep -c 'handed_off=true' "${server_log}")
log "calls ran on ${ran_on} of ${slots} slots; ${handed} were handed off"
((${#failed[@]} == 0)) || die "failed: ${failed[*]}"
((ran_on > 1 && handed > 0)) || die "no call was routed to another slot"
log "every case passed through routing by message"
