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
# Each implementation runs three servers; the client also gets a dead
# address first, so pick_first has to move past it.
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
printf '%-8s %-18s %s\n' server case result
port=${BASE_PORT}
IFS=, read -ra impls <<<"${IMPLS}"
for impl in "${impls[@]}"; do
  dead=$((port + 9))
  addrs="127.0.0.1:${dead}"
  for i in 0 1 2; do
    p=$((port + i))
    container="lb-interop-${impl}-${p}"
    INTEROP_CONTAINER_NAME="${container}" $(server_cmd "${impl}" "${p}") \
      >"${logs}/server-${impl}-${p}.log" 2>&1 &
    pids+=($!)
    [[ "${impl}" == cpp ]] && containers+=("${container}")
    addrs+=",127.0.0.1:${p}"
  done
  for i in 0 1 2; do
    wait_port $((port + i)) 120 || die "the ${impl} server on port $((port + i)) did not start"
  done
  for case in lb_pick_first lb_round_robin lb_service_config; do
    if timeout --kill-after=10 60 "${COMPIO_INTEROP_CLIENT}" \
      --server_addresses="${addrs}" --test_case="${case}" \
      >"${logs}/client-${impl}-${case}.log" 2>&1; then
      result=PASS
    else
      result="FAIL ($(tail -n 1 "${logs}/client-${impl}-${case}.log"))"
      failed=1
    fi
    printf '%-8s %-18s %s\n' "${impl}" "${case}" "${result}"
  done
  cleanup
  port=$((port + 20))
done
exit "${failed}"
