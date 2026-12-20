#!/usr/bin/env bash
# grpclb interop (gRFC A26): grpc-compio's client, with the grpclb policy,
# against grpc-go's fake balancer (interop/fake_grpclb) listing three
# servers of one implementation. Calls must reach every server through the
# balancer's server list. Build the balancer with scripts/interop/build-go.sh.
#
#   scripts/interop/grpclb.sh [options]
#
# Options:
#   -i, --impls LIST   servers behind the balancer (default: go and compio,
#                      the ones whose binaries are built)
#       --base-port N  first port (default 10500)
set -uo pipefail
. "$(dirname "$0")/lib.sh"

IMPLS=""
BASE_PORT=10500
while (($#)); do
  case "$1" in
    -i | --impls) IMPLS="$2"; shift 2 ;;
    --base-port) BASE_PORT="$2"; shift 2 ;;
    -h | --help) sed -n '2,/^set /p' "$0" | sed 's/^# \{0,1\}//; $d'; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
done

BALANCER="${INTEROP_BIN}/go-fake-grpclb"
[[ -x "${BALANCER}" ]] || die "build the balancer first: scripts/interop/build-go.sh"
[[ -x "${COMPIO_INTEROP_CLIENT}" ]] ||
  die "build the client first: cargo build --release -p grpc-compio-interop"

server_cmd() { # impl port
  case "$1" in
    go) echo "${INTEROP_BIN}/go-interop-server --port=$2" ;;
    compio) echo "${COMPIO_INTEROP_SERVER} --port=$2" ;;
    *) die "unknown implementation: $1" ;;
  esac
}
built() { # impl
  case "$1" in
    go) [[ -x "${INTEROP_BIN}/go-interop-server" ]] ;;
    compio) [[ -x "${COMPIO_INTEROP_SERVER}" ]] ;;
  esac
}
if [[ -z "${IMPLS}" ]]; then
  for impl in go compio; do built "${impl}" && IMPLS+="${IMPLS:+,}${impl}"; done
fi
[[ -n "${IMPLS}" ]] || die "no server binaries built; see interop/README.md"

pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "${pid}" 2>/dev/null; done
  pids=()
}
trap cleanup EXIT

wait_port() { # port seconds
  local deadline=$((SECONDS + $2))
  until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do
    ((SECONDS < deadline)) || return 1
    sleep 0.2
  done
}

logs="${INTEROP_CACHE}/logs/grpclb"
mkdir -p "${logs}"
failed=0
SERVICE=lb-interop
printf '%-8s %-12s %s\n' servers case result
port=${BASE_PORT}
IFS=, read -ra impls <<<"${IMPLS}"
for impl in "${impls[@]}"; do
  addrs=""
  for i in 0 1 2; do
    p=$((port + i))
    # shellcheck disable=SC2086
    $(server_cmd "${impl}" "${p}") >"${logs}/server-${impl}-${p}.log" 2>&1 &
    pids+=($!)
    addrs+="${addrs:+,}127.0.0.1:${p}"
  done
  lb_port=$((port + 9))
  "${BALANCER}" --port="${lb_port}" --backend_addrs="${addrs}" --service_name="${SERVICE}" \
    >"${logs}/balancer-${impl}.log" 2>&1 &
  pids+=($!)
  for p in $((port)) $((port + 1)) $((port + 2)) "${lb_port}"; do
    wait_port "${p}" 60 || die "nothing listens on port ${p}"
  done
  if timeout --kill-after=10 60 "${COMPIO_INTEROP_CLIENT}" --test_case=lb_grpclb \
    --server_addresses="${addrs}" --balancer_address="127.0.0.1:${lb_port}" \
    --grpclb_service_name="${SERVICE}" >"${logs}/client-${impl}.log" 2>&1; then
    result=PASS
  else
    result="FAIL ($(tail -n 1 "${logs}/client-${impl}.log"))"
    failed=1
  fi
  printf '%-8s %-12s %s\n' "${impl}" lb_grpclb "${result}"
  cleanup
  port=$((port + 20))
done
exit "${failed}"
