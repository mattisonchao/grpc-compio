#!/usr/bin/env bash
# Load-balancing interop: grpc-compio's client against several servers of
# one implementation at once. Not part of gRPC's interop test descriptions,
# which use one server; these are grpc-compio's own lb_* cases:
#
#   lb_pick_first      every call goes to the first address that is up
#   lb_round_robin     calls take the servers that are up in turn, evenly
#   lb_service_config  as lb_round_robin, with round_robin chosen by a
#                      service config's loadBalancingConfig
#
# and the 0.5 policies, each chosen by a service config:
#
#   lb_least_request         a call held open on one server sends later
#                            calls mostly to the others
#   lb_ring_hash             requestHashHeader (gRFC A76): each key always
#                            reaches one server, and keys reach several
#   lb_weighted_round_robin  per-call ORCA with equal utilization: the
#                            spread follows each server's reported qps
#                            (grpc-compio servers, --orca_per_query_qps)
#   lb_outlier_detection     a server that fails every call is ejected
#                            (grpc-compio servers, --default_rpc_behavior)
#
# Each implementation runs three servers; the client also gets a dead
# address first, so pick_first has to move past it. Cases an
# implementation's servers can't serve are skipped with the reason. The tree
# policies (priority, weighted_target, ...) are left to 0.6's xDS interop.
#
#   scripts/interop/lb.sh [options]
#
# Options:
#   -i, --impls LIST   servers to run against (default: go, cpp and compio,
#                      the ones whose binaries are built)
#       --base-port N  first server port (default 10300)
set -uo pipefail
. "$(dirname "$0")/lib.sh"

IMPLS=""
BASE_PORT=10300
while (($#)); do
  case "$1" in
    -i | --impls) IMPLS="$2"; shift 2 ;;
    --base-port) BASE_PORT="$2"; shift 2 ;;
    -h | --help) sed -n '2,/^set /p' "$0" | sed 's/^# \{0,1\}//; $d'; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
done

server_cmd() { # impl port
  case "$1" in
    go) echo "${INTEROP_BIN}/go-interop-server --port=$2" ;;
    cpp) echo "${INTEROP_BIN}/cpp-interop-server --port=$2" ;;
    compio) echo "${COMPIO_INTEROP_SERVER} --port=$2" ;;
    *) die "unknown implementation: $1" ;;
  esac
}
built() { # impl
  case "$1" in
    go) [[ -x "${INTEROP_BIN}/go-interop-server" ]] ;;
    cpp) [[ -x "${INTEROP_BIN}/cpp-interop-server" ]] ;;
    compio) [[ -x "${COMPIO_INTEROP_SERVER}" ]] ;;
  esac
}

[[ -x "${COMPIO_INTEROP_CLIENT}" ]] ||
  die "build the client first: cargo build --release -p grpc-compio-interop"
if [[ -z "${IMPLS}" ]]; then
  for impl in go cpp compio; do built "${impl}" && IMPLS+="${IMPLS:+,}${impl}"; done
fi
[[ -n "${IMPLS}" ]] || die "no server binaries built; see interop/README.md"

pids=()
containers=()
cleanup() {
  for pid in "${pids[@]}"; do kill "${pid}" 2>/dev/null; done
  for c in "${containers[@]}"; do docker rm -f "${c}" >/dev/null 2>&1; done
  pids=()
  containers=()
}
trap cleanup EXIT

wait_port() { # port seconds
  local deadline=$((SECONDS + $2))
  until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do
    ((SECONDS < deadline)) || return 1
    sleep 0.2
  done
}

logs="${INTEROP_CACHE}/logs/lb"
mkdir -p "${logs}"
failed=0
printf '%-8s %-24s %s\n' server case result

# Why a case can't run against an implementation's servers.
skip_reason() { # impl case
  case "$1:$2" in
    go:lb_weighted_round_robin | cpp:lb_weighted_round_robin)
      echo "its per-call ORCA (TestOrcaReport) has no qps, which weighted_round_robin weighs by (gRFC A58)" ;;
    go:lb_outlier_detection | cpp:lb_outlier_detection)
      echo "it can't be made to fail every call; grpc-compio's server can (--default_rpc_behavior)" ;;
  esac
}

# start_servers <impl> <port> <extra-args-of-server-0> <...-1> <...-2>:
# three servers on port..port+2; sets addrs (a dead address first).
start_servers() {
  local impl="$1" port="$2" i p container
  shift 2
  addrs="127.0.0.1:$((port + 9))"
  for i in 0 1 2; do
    p=$((port + i))
    container="lb-interop-${impl}-${p}"
    # shellcheck disable=SC2086
    INTEROP_CONTAINER_NAME="${container}" $(server_cmd "${impl}" "${p}") $1 \
      >"${logs}/server-${impl}-${p}.log" 2>&1 &
    pids+=($!)
    [[ "${impl}" == cpp ]] && containers+=("${container}")
    addrs+=",127.0.0.1:${p}"
    shift
  done
  for i in 0 1 2; do
    wait_port $((port + i)) 120 || die "the ${impl} server on port $((port + i)) did not start"
  done
}

# run_case <impl> <case> [client args...]
run_case() {
  local impl="$1" case="$2" result why
  shift 2
  why="$(skip_reason "${impl}" "${case}")"
  if [[ -n "${why}" ]]; then
    printf '%-8s %-24s %s\n' "${impl}" "${case}" "SKIP (${why})"
    return
  fi
  if timeout --kill-after=10 60 "${COMPIO_INTEROP_CLIENT}" \
    --server_addresses="${addrs}" --test_case="${case}" "$@" \
    >"${logs}/client-${impl}-${case}.log" 2>&1; then
    result=PASS
  else
    result="FAIL ($(tail -n 1 "${logs}/client-${impl}-${case}.log"))"
    failed=1
  fi
  printf '%-8s %-24s %s\n' "${impl}" "${case}" "${result}"
}

# The weighted_round_robin case's per-query qps, by server.
QPS=(100 300 100)
port=${BASE_PORT}
IFS=, read -ra impls <<<"${IMPLS}"
for impl in "${impls[@]}"; do
  if [[ "${impl}" == compio ]]; then
    start_servers "${impl}" "${port}" "--orca_per_query_qps=${QPS[0]}" \
      "--orca_per_query_qps=${QPS[1]}" "--orca_per_query_qps=${QPS[2]}"
  else
    start_servers "${impl}" "${port}" "" "" ""
  fi
  for case in lb_pick_first lb_round_robin lb_service_config lb_least_request lb_ring_hash; do
    run_case "${impl}" "${case}"
  done
  run_case "${impl}" lb_weighted_round_robin "--server_qps=$(IFS=,; echo "${QPS[*]}")"
  cleanup
  # outlier_detection: the third server fails every call.
  if [[ -z "$(skip_reason "${impl}" lb_outlier_detection)" ]]; then
    start_servers "${impl}" $((port + 10)) "" "" "--default_rpc_behavior=error-code-14"
  fi
  run_case "${impl}" lb_outlier_detection
  cleanup
  port=$((port + 20))
done
# The official clients can't be controls: their interop clients take one
# --server_host and don't report which server answered each call. grpc-go's
# xDS interop client does, and 0.6's xDS interop runs these policies with it.
for client in go cpp; do
  printf '%-8s %-24s %s\n' "(${client} client)" "all" \
    "SKIP (its interop client calls one server and doesn't report which answered; see interop/README.md)"
done
exit "${failed}"
