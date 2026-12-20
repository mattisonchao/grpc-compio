#!/usr/bin/env bash
# Trace propagation interop (gRFC A72; #118), both ways, with grpc-go and
# grpc-java. For each peer P:
#
# - compio -> P -> compio: grpc-compio's client calls P's server, which
#   relays the call to a grpc-compio server;
# - P -> compio -> P: P's client calls a grpc-compio server, which relays it
#   to P's server.
#
# Each runs with W3C traceparent (w3c) and with grpc-trace-bin (bin). Every
# process exports its spans; `interop-tracepeer check` then checks they make
# one trace: one root, every parent present, and each server call span a
# child of the calling attempt in the other process.
#
#   scripts/interop/tracing.sh [--base-port PORT] [--peers go,java] [--propagators w3c,bin]
#
# Needs grpc-compio's peer (cargo build --release -p grpc-compio-interop
# --bin interop-tracepeer) and each listed peer: build-go.sh builds
# go-tracepeer, build-java-tracepeer.sh the java-tracepeer image and wrapper.
set -uo pipefail
. "$(dirname "$0")/lib.sh"

port=10700
propagators=w3c,bin
peers=go,java
while (($#)); do
  case "$1" in
    --base-port) port="$2"; shift 2 ;;
    --propagators) propagators="$2"; shift 2 ;;
    --peers) peers="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

COMPIO_PEER="${COMPIO_TRACEPEER:-${INTEROP_ROOT}/target/release/interop-tracepeer}"
GO_PEER="${GO_TRACEPEER:-${INTEROP_BIN}/go-tracepeer}"
JAVA_PEER="${JAVA_TRACEPEER:-${INTEROP_BIN}/java-tracepeer}"
[[ -x "${COMPIO_PEER}" ]] || die "no ${COMPIO_PEER}: cargo build --release -p grpc-compio-interop --bin interop-tracepeer"
IFS=, read -ra others <<<"${peers}"
for p in "${others[@]}"; do
  case "${p}" in
    go) [[ -x "${GO_PEER}" ]] || die "no ${GO_PEER}: scripts/interop/build-go.sh" ;;
    java) [[ -x "${JAVA_PEER}" ]] || die "no ${JAVA_PEER}: scripts/interop/build-java-tracepeer.sh" ;;
    *) die "unknown peer ${p} (go or java)" ;;
  esac
done
logs="${INTEROP_CACHE}/logs/tracing"
mkdir -p "${logs}"

pids=()
cleanup() { local pid; for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done; pids=(); }
trap cleanup EXIT

wait_port() { # port
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.2
  done
  return 1
}

peer() { # compio|go
  case "$1" in compio) echo "${COMPIO_PEER}" ;; go) echo "${GO_PEER}" ;; java) echo "${JAVA_PEER}" ;; esac
}

failed=0
rows=()
run() { # first middle propagator
  local first="$1" middle="$2" prop="$3" leaf="$1"
  local name="${first}-${middle}-${leaf}-${prop}" dir="${logs}/${first}-${middle}-${leaf}-${prop}"
  rm -rf "${dir}" && mkdir -p "${dir}"
  local leaf_port=$port middle_port=$((port + 1))
  port=$((port + 2))
  "$(peer "${leaf}")" server --port="${leaf_port}" --propagator="${prop}" \
    --spans="${dir}/leaf.jsonl" >"${dir}/leaf.log" 2>&1 &
  pids+=($!)
  "$(peer "${middle}")" server --port="${middle_port}" --next="localhost:${leaf_port}" \
    --propagator="${prop}" --spans="${dir}/middle.jsonl" >"${dir}/middle.log" 2>&1 &
  pids+=($!)
  local result=FAIL
  if wait_port "${leaf_port}" && wait_port "${middle_port}" \
    && "$(peer "${first}")" client --server="localhost:${middle_port}" --propagator="${prop}" \
      --spans="${dir}/client.jsonl" >"${dir}/client.log" 2>&1; then
    # The servers export each span as it ends; give the last ones a moment.
    sleep 1
    if "${COMPIO_PEER}" check --spans="${dir}/client.jsonl,${dir}/middle.jsonl,${dir}/leaf.jsonl" \
      >"${dir}/check.log" 2>&1; then
      result=PASS
    fi
  fi
  cleanup
  [[ ${result} == PASS ]] || { failed=1; log "${name} failed; see ${dir}"; cat "${dir}/check.log" 2>/dev/null >&2; }
  rows+=("$(printf '%-28s %s' "${name}" "${result}")")
}

IFS=, read -ra props <<<"${propagators}"
for p in "${others[@]}"; do
  for prop in "${props[@]}"; do
    run compio "${p}" "${prop}"
    run "${p}" compio "${prop}"
  done
done

printf '%-28s %s\n' "case (client-middle-leaf)" result
printf '%s\n' "${rows[@]}"
exit "${failed}"
