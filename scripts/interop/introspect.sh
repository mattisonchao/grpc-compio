#!/usr/bin/env bash
# Health (grpc.health.v1) and reflection (v1, v1alpha) interop, both ways:
#
# - grpc-go (our peer in interop/go/introspect, built by build-go.sh) and
#   gRPC C++ (grpc_cli, in the image build-cpp.sh makes) against
#   grpc-compio's interop server, which also serves health and reflection;
# - grpc-compio's introspect client against the grpc-go peer's server;
# - client-side health checks (gRFC A17) each way: a call goes through to a
#   server that reports the test service SERVING, and not to one that
#   reports NOT_SERVING.
#
#   scripts/interop/introspect.sh [--base-port PORT]
#
# Run by validate.sh when its phases include 0.2. A side that isn't built is
# skipped with a note.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10500
while (($#)); do
  case "$1" in
    --base-port) port="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

COMPIO_INTROSPECT="${COMPIO_INTROSPECT:-${INTEROP_ROOT}/target/release/interop-introspect}"
GO_PEER="${INTEROP_BIN}/go-introspect"
CPP_CLI="${INTEROP_BIN}/cpp-grpc-cli"
logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"

CASES=(health_check health_watch health_list reflection_v1 reflection_v1alpha client_health_serving)
rows=()
failed=0
pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null; wait "$p" 2>/dev/null; done; }
trap cleanup EXIT

wait_port() { # port
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.2
  done
  return 1
}

start() { # name port command...
  local name="$1" p="$2"
  shift 2
  "$@" >"${logs}/introspect-server-${name}.log" 2>&1 &
  pids+=($!)
  wait_port "${p}" || { log "${name} server did not start; see ${logs}/introspect-server-${name}.log"; return 1; }
}

record() { # client server case rc
  local result=PASS
  (($4)) && { result=FAIL; failed=1; }
  printf '%s %s (%s -> %s)\n' "${result}" "$3" "$1" "$2"
  rows+=("| $1 | $2 | $3 | ${result} |")
}

run_case() { # client server case log command...
  local client="$1" server="$2" name="$3" out="$4"
  shift 4
  timeout 60 "$@" >"${out}" 2>&1
  record "${client}" "${server}" "${name}" $?
}

# grpc_cli prints what it got; each case checks the output for its marker.
cpp_case() { # port case marker grpc_cli-args...
  local p="$1" name="$2" marker="$3"
  shift 3
  local out="${logs}/cpp-to-compio-${name}.txt"
  timeout 120 "${CPP_CLI}" "$@" >"${out}" 2>&1
  local rc=$?
  ((rc == 0)) && ! grep -q -- "${marker}" "${out}" && rc=1
  record cpp compio "${name}" "${rc}"
}

serving=$((port + 1))
not_serving=$((port + 2))
if [[ -x "${COMPIO_INTEROP_SERVER}" ]]; then
  start compio "${serving}" "${COMPIO_INTEROP_SERVER}" --port="${serving}" || exit 1
  start compio-not-serving "${not_serving}" "${COMPIO_INTEROP_SERVER}" --port="${not_serving}" --health_status=NOT_SERVING || exit 1
  if [[ -x "${GO_PEER}" ]]; then
    for c in "${CASES[@]}"; do
      run_case go compio "$c" "${logs}/go-to-compio-${c}.txt" \
        "${GO_PEER}" client --server_port="${serving}" --test_case="$c"
    done
    run_case go compio client_health_not_serving "${logs}/go-to-compio-client_health_not_serving.txt" \
      "${GO_PEER}" client --server_port="${not_serving}" --test_case=client_health_not_serving
  else
    log "skipping the grpc-go client: ${GO_PEER} not built (build-go.sh)"
  fi
  if [[ -x "${CPP_CLI}" ]]; then
    addr="localhost:${serving}"
    cpp_case "${serving}" reflection_list "grpc.testing.TestService" ls "${addr}"
    cpp_case "${serving}" reflection_describe "rpc UnaryCall" ls "${addr}" grpc.testing.TestService -l
    cpp_case "${serving}" health_check "status: SERVING" \
      call "${addr}" grpc.health.v1.Health.Check 'service: "grpc.testing.TestService"'
  else
    log "skipping the C++ client: ${CPP_CLI} not built (build-cpp.sh)"
  fi
else
  log "skipping grpc-compio's server: ${COMPIO_INTEROP_SERVER} not built"
fi

go_serving=$((port + 3))
go_not_serving=$((port + 4))
if [[ -x "${COMPIO_INTROSPECT}" && -x "${GO_PEER}" ]]; then
  start go "${go_serving}" "${GO_PEER}" server --port="${go_serving}" || exit 1
  start go-not-serving "${go_not_serving}" "${GO_PEER}" server --port="${go_not_serving}" --health_status=NOT_SERVING || exit 1
  for c in "${CASES[@]}"; do
    run_case compio go "$c" "${logs}/compio-to-go-${c}.txt" \
      "${COMPIO_INTROSPECT}" --server_port="${go_serving}" --test_case="$c"
  done
  run_case compio go client_health_not_serving "${logs}/compio-to-go-client_health_not_serving.txt" \
    "${COMPIO_INTROSPECT}" --server_port="${go_not_serving}" --test_case=client_health_not_serving
else
  log "skipping grpc-compio's client against grpc-go: build interop-introspect and go-introspect"
fi

printf '| Client | Server | Case | Result |\n| --- | --- | --- | --- |\n'
printf '%s\n' "${rows[@]}"
if ((failed)); then
  echo "health and reflection interop: FAILED"
  exit 1
fi
echo "health and reflection interop: all passed"
