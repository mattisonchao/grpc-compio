#!/usr/bin/env bash
# Steering interop (#26): stock grpc-go, grpc-java and @grpc/grpc-js clients
# steer calls to the core that owns them on grpc-compio's
# interop-steer-server, with the code of skills/core-routing/generic-clients.md
# (a dialer, a ProxyDetector, channel options) and nothing forked.
#
#   scripts/interop/steer.sh [--clients go,java,node] [--cores N] [--base-port PORT]
#
# Each client, over plaintext and over TLS, checks for keys 0..2N-1 that an
# ordinary call runs on the key's owner core and carries compio-owner-core
# naming it, and that the same call on a connection steered to that core
# (CONNECT core-K before TLS and HTTP/2) runs there with no hint and keeps
# the server's real name as :authority. A connection steered past the
# server's cores still serves, through the hop.
#
# Over TLS, Java and Node dial foo.test.google.fr (the test certificate's
# name, mapped to 127.0.0.1 in their containers) with no override, so the TLS
# name and :authority come from the channel's target as the guide says. Go
# dials localhost with the name set in its credentials.
#
# Needs build-go.sh (go-steer-client and the test certificates in grpc-go's
# testdata), build-steer.sh (the Java and Node images) and
# interop-steer-server (`just interop-build`).
set -uo pipefail
. "$(dirname "$0")/lib.sh"

clients="go,java,node"
cores=4
port=10700
while (($#)); do
  case "$1" in
    --clients) clients="$2"; shift 2 ;;
    --cores) cores="$2"; shift 2 ;;
    --base-port) port="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

SERVER="${COMPIO_STEER_SERVER}"
GO_CLIENT="${INTEROP_BIN}/go-steer-client"
JAVA_IMAGE="grpc-compio-interop-java:${GRPC_JAVA_VERSION}"
NODE_IMAGE="grpc-compio-interop-node:${GRPC_JS_VERSION}"
certs="${INTEROP_CACHE}/src/grpc-go-${GRPC_GO_VERSION}/testdata"
for need in "${SERVER}" "${certs}/ca.pem"; do
  [[ -e "${need}" ]] || die "${need} is missing: run build-go.sh and just interop-build"
done
[[ ",${clients}," != *,go,* || -x "${GO_CLIENT}" ]] || die "${GO_CLIENT} is missing: run build-go.sh"
for image in ${clients//,/ }; do
  case "${image}" in
    java) docker image inspect "${JAVA_IMAGE}" >/dev/null 2>&1 || die "${JAVA_IMAGE} is missing: run build-steer.sh" ;;
    node) docker image inspect "${NODE_IMAGE}" >/dev/null 2>&1 || die "${NODE_IMAGE} is missing: run build-steer.sh" ;;
  esac
done

logs="${INTEROP_CACHE}/logs"
mkdir -p "${logs}"
pids=()
stop() { for p in "${pids[@]}"; do kill "${p}" 2>/dev/null; wait "${p}" 2>/dev/null; done; }
trap stop EXIT

wait_port() {
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.2
  done
  return 1
}

plain_port=$((port + 1))
tls_port=$((port + 2))
"${SERVER}" --port="${plain_port}" --cores="${cores}" >"${logs}/steer-server-plain.log" 2>&1 &
pids+=($!)
"${SERVER}" --port="${tls_port}" --cores="${cores}" --use_tls=true --test_certs_dir="${certs}" \
  >"${logs}/steer-server-tls.log" 2>&1 &
pids+=($!)
if ! { wait_port "${plain_port}" && wait_port "${tls_port}"; }; then
  die "the steer server did not start; see ${logs}/steer-server-*.log"
fi

docker_run() { # image args...
  local image="$1"
  shift
  docker run --rm --network host --add-host foo.test.google.fr:127.0.0.1 \
    -v "$(cd "${certs}" && pwd):/certs:ro" "${image}" "$@"
}

run_client() { # client tls
  local c="$1" tls="$2" p="${plain_port}"
  [[ "${tls}" == tls ]] && p="${tls_port}"
  local common=(--server_port="${p}" --cores="${cores}")
  case "${c}/${tls}" in
    go/plain) "${GO_CLIENT}" --server_host=localhost "${common[@]}" ;;
    go/tls) "${GO_CLIENT}" --server_host=localhost "${common[@]}" --use_tls \
      --ca_file="${certs}/ca.pem" --server_host_override=foo.test.google.fr ;;
    java/plain) docker_run "${JAVA_IMAGE}" --server_host=localhost "${common[@]}" ;;
    node/plain) docker_run "${NODE_IMAGE}" --server_host=localhost "${common[@]}" ;;
    java/tls) docker_run "${JAVA_IMAGE}" --server_host=foo.test.google.fr "${common[@]}" --use_tls --ca_file=/certs/ca.pem ;;
    node/tls) docker_run "${NODE_IMAGE}" --server_host=foo.test.google.fr "${common[@]}" --use_tls --ca_file=/certs/ca.pem ;;
    *) die "unknown client ${c}" ;;
  esac
}

rows=()
failed=0
for c in ${clients//,/ }; do
  for tls in plain tls; do
    out="${logs}/steer-${c}-${tls}.txt"
    # Each client bounds every call with a 10 s deadline, so no timeout here.
    if run_client "${c}" "${tls}" >"${out}" 2>&1; then
      rows+=("| ${c} | ${tls} | passed | |")
    else
      failed=1
      rows+=("| ${c} | ${tls} | FAILED | $(grep -m1 FAIL "${out}" | cut -c1-120) |")
      sed 's/^/    /' "${out}" >&2
    fi
    log "${c} over ${tls}: $(tail -n 1 "${out}")"
  done
done

printf '| Client | Transport | Result | First failure |\n| --- | --- | --- | --- |\n'
printf '%s\n' "${rows[@]}"
if ((failed)); then
  echo "Steering interop: FAILED"
  exit 1
fi
echo "Steering interop: all passed"
