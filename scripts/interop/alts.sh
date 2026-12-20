#!/usr/bin/env bash
# ALTS interop against gRPC C++, without Google Cloud.
#
#   scripts/interop/alts.sh build [--interop]  # build the image (see below)
#   scripts/interop/alts.sh check              # our handshake vs C++'s fake handshaker
#   scripts/interop/alts.sh cpp-pair           # C++ client vs C++ server over ALTS (checks the setup)
#   scripts/interop/alts.sh full               # C++ client/server vs ours over ALTS (not ready yet)
#
# gRPC C++ ships a fake ALTS handshaker server in its test tree
# (//test/core/tsi/alts/fake_handshaker:fake_handshaker_server, flags
# --handshaker_port, default 55056 on [::1], and --peer_identity). It runs a
# fixed exchange of literal frames and hands both sides 1024 zero bytes of
# key data, the peer identity from its flag and "local_identity", so two
# separate instances interoperate: each side of a connection can use its own.
#
# The image grpc-compio-interop-cpp-alts:<GRPC_CPP_VERSION> holds that
# server, and with `build --interop` also interop_client and interop_server,
# built with Bazel at the version pinned in interop/versions.env. It is
# separate from build-cpp.sh's image. Bazel runs with --jobs=4 by default
# (ALTS_BAZEL_FLAGS overrides); its output base sits in a BuildKit cache
# mount, so `build --interop` after `build` reuses the first build.
#
# C++'s ALTS credentials (interop_client/interop_server --use_alts) take no
# handshaker address: they dial dns:///metadata.google.internal.:8080, and
# return no credentials off Google Cloud, which they detect by reading
# /sys/class/dmi/id/product_name ("Google" or "Google Compute Engine"). In a
# container both are arranged: a file with that product name is bind-mounted
# over the sysfs file, metadata.google.internal maps to ::1 in /etc/hosts,
# and the fake handshaker listens on [::1]:8080 inside the container.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

IMAGE="${ALTS_INTEROP_IMAGE:-grpc-compio-interop-cpp-alts:${GRPC_CPP_VERSION}}"
NETWORK="${ALTS_INTEROP_NETWORK:-grpc-compio-alts}"
HANDSHAKER_PORT="${ALTS_HANDSHAKER_PORT:-55056}"
# The cargo command `check` runs; e.g. a wrapper that picks a build slot.
CARGO="${CARGO:-cargo}"

usage() { sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

build() {
  local targets="//test/core/tsi/alts/fake_handshaker:fake_handshaker_server"
  if [[ "${1:-}" == "--interop" ]]; then
    targets="${targets} //test/cpp/interop:interop_client //test/cpp/interop:interop_server"
  fi
  log "building ${IMAGE}: ${targets}"
  DOCKER_BUILDKIT=1 docker build \
    --build-arg "GRPC_CPP_VERSION=${GRPC_CPP_VERSION}" \
    --build-arg "BAZELISK_VERSION=${BAZELISK_VERSION}" \
    --build-arg "BAZEL_FLAGS=${ALTS_BAZEL_FLAGS:---jobs=4}" \
    --build-arg "TARGETS=${targets}" \
    -t "${IMAGE}" -f - "${INTEROP_DIR}" <<'DOCKERFILE'
FROM ubuntu:24.04 AS build
ARG GRPC_CPP_VERSION
ARG BAZELISK_VERSION
ARG BAZEL_FLAGS
ARG TARGETS
ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential clang ca-certificates curl git python3 python-is-python3 zip unzip \
 && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /usr/local/bin/bazel \
      "https://github.com/bazelbuild/bazelisk/releases/download/${BAZELISK_VERSION}/bazelisk-linux-${TARGETARCH}" \
 && chmod +x /usr/local/bin/bazel
RUN git clone --depth 1 --branch "${GRPC_CPP_VERSION}" https://github.com/grpc/grpc /src/grpc
WORKDIR /src/grpc
RUN --mount=type=cache,id=grpc-compio-alts-bazel,target=/root/.cache/bazel \
    bazel build -c opt ${BAZEL_FLAGS} ${TARGETS} \
 && mkdir -p /out \
 && for t in ${TARGETS}; do \
      p="${t#//}"; cp "bazel-bin/${p%%:*}/${p##*:}" /out/; \
    done

FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
DOCKERFILE
}

# Starts C++'s fake handshaker on the host's [::1]:HANDSHAKER_PORT.
start_handshaker() {
  docker rm -f grpc-compio-alts-handshaker >/dev/null 2>&1 || true
  docker run -d --rm --init --network host --name grpc-compio-alts-handshaker "${IMAGE}" \
    fake_handshaker_server --handshaker_port="${HANDSHAKER_PORT}" --peer_identity=peer_identity >/dev/null
  for _ in $(seq 50); do
    if (exec 3<>"/dev/tcp/::1/${HANDSHAKER_PORT}") 2>/dev/null; then return 0; fi
    sleep 0.2
  done
  docker logs grpc-compio-alts-handshaker >&2 || true
  die "fake handshaker did not start on [::1]:${HANDSHAKER_PORT}"
}

stop_handshaker() { docker rm -f grpc-compio-alts-handshaker >/dev/null 2>&1 || true; }

# Our client and server handshakes (crate grpc-compio-alts), each over its own
# DoHandshake call to C++'s fake handshaker, against each other.
check() {
  start_handshaker
  trap stop_handshaker EXIT
  (cd "${INTEROP_ROOT}" && ALTS_INTEROP_HANDSHAKER="http://[::1]:${HANDSHAKER_PORT}" \
    ${CARGO} test -p grpc-compio-alts --lib cpp_fake_handshaker_interop -- --ignored --nocapture)
}

# Runs `command` in a container that looks like Google Cloud to C++'s ALTS
# credentials, with C++'s fake handshaker at metadata.google.internal:8080.
#   alts_container <name> <peer identity> <docker run flags...> -- <command...>
alts_container() {
  local name="$1" peer="$2"; shift 2
  local flags=()
  while [[ "$1" != "--" ]]; do flags+=("$1"); shift; done
  shift
  local product="${INTEROP_CACHE}/alts-product-name"
  echo "Google Compute Engine" > "${product}"
  docker run --rm --init --name "${name}" --network "${NETWORK}" \
    -v "${product}:/sys/class/dmi/id/product_name:ro" \
    --add-host metadata.google.internal:::1 --add-host metadata.google.internal.:::1 \
    "${flags[@]}" "${IMAGE}" bash -c \
    'fake_handshaker_server --handshaker_port=8080 --peer_identity="$0" & sleep 1; exec "$@"' \
    "${peer}" "$@"
}

cpp_pair() {
  docker network create "${NETWORK}" >/dev/null 2>&1 || true
  docker rm -f grpc-compio-alts-server >/dev/null 2>&1 || true
  alts_container grpc-compio-alts-server client@alts.test -d -- \
    interop_server --use_alts --port=10000 >/dev/null
  trap 'docker rm -f grpc-compio-alts-server >/dev/null 2>&1 || true' EXIT
  sleep 2
  local status=0
  for case in empty_unary large_unary ping_pong; do
    if alts_container grpc-compio-alts-client server@alts.test -- \
      interop_client --use_alts --server_host=grpc-compio-alts-server --server_port=10000 \
      --test_case="${case}"; then
      log "C++ -> C++ over ALTS: ${case} ok"
    else
      log "C++ -> C++ over ALTS: ${case} FAILED"; status=1
    fi
  done
  return "${status}"
}

# What is left before grpc-compio speaks ALTS to C++'s interop binaries:
# the record protocol (frames sealed with AES-128-GCM), the core's
# transport security hook (Endpoint/Server handshaker_with), and an
# --use_alts flag with a handshaker address on interop/compio's client and
# server. Once they exist, `full` runs, in both directions:
#   - our interop_server --use_alts --alts_handshaker_service_address=[::1]:PORT
#     (C++'s fake handshaker from start_handshaker) on the host, and C++'s
#     interop_client in alts_container dialing it through host-gateway;
#   - C++'s interop_server in alts_container, and our interop_client with
#     --use_alts and the handshaker address dialing it.
# The C++ side checks no target identity, so the fake's fixed identities are
# accepted; ours must not be given target service accounts.
full() {
  if [[ "${ALTS_FULL:-0}" != "1" ]]; then
    die "grpc-compio's interop binaries can't use ALTS yet (record protocol, core handshaker hook and --use_alts pending); see the comment above full() in $0"
  fi
  docker network create "${NETWORK}" >/dev/null 2>&1 || true
  start_handshaker
  trap 'stop_handshaker; docker rm -f grpc-compio-alts-server >/dev/null 2>&1 || true' EXIT
  local status=0 port=10010
  "${COMPIO_INTEROP_SERVER}" --port="${port}" --use_alts \
    --alts_handshaker_service_address="[::1]:${HANDSHAKER_PORT}" &
  local server=$!
  sleep 1
  for case in empty_unary large_unary ping_pong; do
    alts_container grpc-compio-alts-client server@alts.test --add-host host.docker.internal:host-gateway -- \
      interop_client --use_alts --server_host=host.docker.internal --server_port="${port}" \
      --test_case="${case}" || status=1
  done
  kill "${server}"
  alts_container grpc-compio-alts-server client@alts.test -d -p 10011:10000 -- \
    interop_server --use_alts --port=10000 >/dev/null
  sleep 2
  for case in empty_unary large_unary ping_pong; do
    "${COMPIO_INTEROP_CLIENT}" --server_host=localhost --server_port=10011 --use_alts \
      --alts_handshaker_service_address="[::1]:${HANDSHAKER_PORT}" --test_case="${case}" || status=1
  done
  return "${status}"
}

case "${1:-}" in
  build) shift; build "$@" ;;
  check) check ;;
  cpp-pair) cpp_pair ;;
  full) full ;;
  *) usage ;;
esac
