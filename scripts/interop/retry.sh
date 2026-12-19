#!/usr/bin/env bash
# Retry and hedging interop (gRFC A6): each client retries or hedges
# empty_unary, under a service config, against grpc-compio's interop server
# set up to fail until a given attempt (its --default_rpc_behavior, the
# rpc-behavior header of gRPC's xDS test server applied to every call).
#
#   scripts/interop/retry.sh [--clients LIST] [--base-port PORT] [-r FILE]
#
# Clients: compio, go, cpp (default: those built). Each scenario expects the
# call to pass or fail; a client that retries more than its policy allows
# would pass a scenario that expects a failure. The official xDS test servers
# can't serve these scenarios (see interop/README.md), so the server is
# always grpc-compio's.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

# name | expect | time limit (s) | server rpc-behavior | policy
SCENARIOS=(
  # Attempts 1 and 2 fail UNAVAILABLE, the second retry succeeds.
  "retry_succeeds|pass|10|succeed-on-retry-attempt-2,error-code-14|retry:3"
  # Same, with two attempts allowed: a third would have succeeded.
  "retry_max_attempts|fail|10|succeed-on-retry-attempt-2,error-code-14|retry:2"
  # INVALID_ARGUMENT is not retryable: a retry would have succeeded.
  "retry_non_retryable|fail|10|succeed-on-retry-attempt-1,error-code-3|retry:3"
  # A non-fatal failure sends the next hedge at once, not after 10 s.
  "hedging_non_fatal|pass|5|succeed-on-retry-attempt-2,error-code-14|hedge:3:10s"
  # The first attempt hangs 30 s; the hedge sent after 0.5 s answers.
  "hedging_delay|pass|10|succeed-on-retry-attempt-1,sleep-30|hedge:2:0.5s"
  # A fatal failure ends the call: another hedge would have succeeded.
  "hedging_fatal|fail|10|succeed-on-retry-attempt-1,error-code-3|hedge:3:10s"
  # Retry throttling: a budget of 10 tokens allows the retry after one
  # failure (9 > 10/2), so the call succeeds; this is the control for the next.
  "retry_throttle_allows|pass|10|succeed-on-retry-attempt-1,error-code-14|throttle:3:10"
  # A budget of 2: one failure leaves 1 token, at most 2/2, so the retry
  # that would have succeeded is never sent.
  "retry_throttled|fail|10|succeed-on-retry-attempt-1,error-code-14|throttle:3:2"
)

# Scenarios a client can't run, with the reason.
# Neither grpc-go nor gRPC C++ hedges: grpc-go ignores hedgingPolicy, and
# gRPC C++ (v1.86.1) accepts it but makes a single attempt, so its
# hedging_fatal would pass for the wrong reason.
declare -A UNSUPPORTED=(
  [go]="hedging_non_fatal hedging_delay hedging_fatal"
  [cpp]="hedging_non_fatal hedging_delay hedging_fatal"
)
declare -A UNSUPPORTED_WHY=(
  [go]="grpc-go does not implement hedging"
  [cpp]="gRPC C++ does not implement hedging (one attempt)"
)

service_config() { # policy
  local kind attempts delay
  IFS=: read -r kind attempts delay <<<"$1"
  local name='"name": [{"service": "grpc.testing.TestService"}]'
  local retry="\"retryPolicy\": {\"maxAttempts\": ${attempts}, \"initialBackoff\": \"0.1s\", \"maxBackoff\": \"0.5s\", \"backoffMultiplier\": 2, \"retryableStatusCodes\": [\"UNAVAILABLE\"]}"
  case "${kind}" in
    retry)
      echo "{\"methodConfig\": [{${name}, ${retry}}]}" ;;
    throttle) # throttle:<attempts>:<maxTokens>
      echo "{\"methodConfig\": [{${name}, ${retry}}], \"retryThrottling\": {\"maxTokens\": ${delay}, \"tokenRatio\": 0.1}}" ;;
    hedge)
      echo "{\"methodConfig\": [{${name}, \"hedgingPolicy\": {\"maxAttempts\": ${attempts}, \"hedgingDelay\": \"${delay}\", \"nonFatalStatusCodes\": [\"UNAVAILABLE\"]}}]}" ;;
  esac
}

client_cmd() {
  case "$1" in
    compio) echo "${COMPIO_INTEROP_CLIENT}" ;;
    go) echo "${INTEROP_BIN}/go-interop-client" ;;
    cpp) echo "${INTEROP_BIN}/cpp-interop-client" ;;
    *) die "unknown client: $1" ;;
  esac
}

clients_csv="" port=10700 report=""
while (($#)); do
  case "$1" in
    --clients) clients_csv="$2"; shift 2 ;;
    --base-port) port="$2"; shift 2 ;;
    -r|--report) report="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done
if [[ -z "${clients_csv}" ]]; then
  for c in compio go cpp; do
    read -r bin _ <<<"$(client_cmd "$c")"
    [[ -x "${bin}" ]] && clients_csv+="${clients_csv:+,}${c}"
  done
fi
IFS=, read -r -a clients <<<"${clients_csv}"
[[ -x "${COMPIO_INTEROP_SERVER}" ]] || die "build grpc-compio's interop server first"

server_pid=""
stop_server() {
  [[ -n "${server_pid}" ]] && { kill "${server_pid}" 2>/dev/null; wait "${server_pid}" 2>/dev/null; }
  server_pid=""
}
trap stop_server EXIT

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
rows=() failures=0
for scenario in "${SCENARIOS[@]}"; do
  IFS='|' read -r name expect limit behavior policy <<<"${scenario}"
  port=$((port + 1))
  "${COMPIO_INTEROP_SERVER}" --port="${port}" --default_rpc_behavior="${behavior}" \
    >"${logs}/retry-server-${name}.log" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 100); do (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break; sleep 0.1; done
  config="$(service_config "${policy}")"
  for c in "${clients[@]}"; do
    if [[ " ${UNSUPPORTED[$c]:-} " == *" ${name} "* ]]; then
      echo "  SKIP   ${c} ${name} (${UNSUPPORTED_WHY[$c]})"
      rows+=("| ${c} | ${name} | skipped: ${UNSUPPORTED_WHY[$c]} |")
      continue
    fi
    out="${logs}/retry-${c}-${name}.txt"
    container="grpc-compio-retry-$$-${port}"
    # shellcheck disable=SC2046
    INTEROP_CONTAINER_NAME="${container}" timeout "${limit}" $(client_cmd "$c") \
      --server_host=localhost --server_port="${port}" --test_case=empty_unary \
      --service_config_json="${config}" >"${out}" 2>&1
    rc=$?
    [[ "$c" == cpp ]] && docker rm -f "${container}" >/dev/null 2>&1
    if ((rc == 124)); then got="timeout"; elif ((rc == 0)); then got="pass"; else got="fail"; fi
    if [[ "${got}" == "${expect}" ]]; then
      echo "  PASS   ${c} ${name} (call ${got}ed as expected)"
      rows+=("| ${c} | ${name} | ok (call: ${got}) |")
    else
      echo "  FAIL   ${c} ${name}: call ${got}, expected ${expect}"
      sed 's/^/         | /' "${out}" | tail -n 5
      rows+=("| ${c} | ${name} | FAILED (call: ${got}, expected ${expect}) |")
      failures=$((failures + 1))
    fi
  done
  stop_server
done

table="$(printf '| Client | Scenario | Result |\n| --- | --- | --- |\n'; printf '%s\n' "${rows[@]}")"
echo "${table}"
[[ -n "${report}" ]] && echo "${table}" >"${report}"
((failures == 0)) || { echo "${failures} scenario(s) failed"; exit 1; }
echo "all scenarios passed"
