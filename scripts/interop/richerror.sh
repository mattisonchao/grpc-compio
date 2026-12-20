#!/usr/bin/env bash
# Rich error details interop (google.rpc.Status in grpc-status-details-bin,
# grpc-compio-types), both ways:
#
# - grpc-go (our peer in interop/go/richerror, built by build-go.sh) reads
#   the details grpc-compio's interop-richerror server sends;
# - grpc-compio's interop-richerror client reads the details the grpc-go
#   peer's server sends.
#
# Cases: rich_error (one detail of each standard type, then one of a type
# neither side knows) and no_details (an error without details).
#
#   scripts/interop/richerror.sh [--base-port PORT]
#
# Run by validate.sh when its phases include 0.9. A side that isn't built is
# skipped with a note.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10600
while (($#)); do
  case "$1" in
    --base-port) port="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

COMPIO_RICHERROR="${COMPIO_RICHERROR:-${INTEROP_ROOT}/target/release/interop-richerror}"
GO_PEER="${INTEROP_BIN}/go-richerror"
logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"

CASES=(rich_error no_details)
rows=()
failed=0
ran=0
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
  "$@" >"${logs}/richerror-server-${name}.log" 2>&1 &
  pids+=($!)
  wait_port "${p}" || { log "${name} server did not start; see ${logs}/richerror-server-${name}.log"; return 1; }
}

run_case() { # client server case log command...
  local client="$1" server="$2" name="$3" out="$4" result=PASS
  shift 4
  timeout 60 "$@" >"${out}" 2>&1 || { result=FAIL; failed=1; }
  ran=1
  printf '%s %s (%s -> %s)\n' "${result}" "${name}" "${client}" "${server}"
  rows+=("| ${client} | ${server} | ${name} | ${result} |")
}

if [[ -x "${COMPIO_RICHERROR}" && -x "${GO_PEER}" ]]; then
  compio_port=$((port + 1))
  go_port=$((port + 2))
  start compio "${compio_port}" "${COMPIO_RICHERROR}" --mode=server --port="${compio_port}" || exit 1
  start go "${go_port}" "${GO_PEER}" server --port="${go_port}" || exit 1
  for c in "${CASES[@]}"; do
    run_case go compio "$c" "${logs}/richerror-go-to-compio-${c}.txt" \
      "${GO_PEER}" client --server_port="${compio_port}" --test_case="$c"
    run_case compio go "$c" "${logs}/richerror-compio-to-go-${c}.txt" \
      "${COMPIO_RICHERROR}" --mode=client --server_port="${go_port}" --test_case="$c"
  done
else
  log "skipping the rich error interop: build interop-richerror (cargo build --release -p grpc-compio-interop) and go-richerror (build-go.sh)"
fi

((ran)) || exit 0
printf '| Client | Server | Case | Result |\n| --- | --- | --- | --- |\n'
printf '%s\n' "${rows[@]}"
if ((failed)); then
  echo "rich error details interop: FAILED"
  exit 1
fi
echo "rich error details interop: all passed"
