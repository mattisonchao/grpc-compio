#!/usr/bin/env bash
# Builds gRPC C++'s observability interop client into a Docker image,
# grpc-compio-interop-cpp-observability:<GRPC_CPP_VERSION>
# (interop/cpp/observability.Dockerfile). The Bazel build takes a while, so
# an existing image is reused; pass --rebuild to build anyway. obs.sh also
# needs the plain C++ interop image (build-cpp.sh).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

IMAGE="${CPP_OBS_INTEROP_IMAGE:-grpc-compio-interop-cpp-observability:${GRPC_CPP_VERSION}}"

if [[ "${1:-}" == "--rebuild" ]] || ! docker image inspect "${IMAGE}" >/dev/null 2>&1; then
  log "building ${IMAGE} (gRPC C++ ${GRPC_CPP_VERSION}, Bazel; this takes a while)"
  DOCKER_BUILDKIT=1 docker build \
    --build-arg "GRPC_CPP_VERSION=${GRPC_CPP_VERSION}" \
    --build-arg "BAZELISK_VERSION=${BAZELISK_VERSION}" \
    -f "${INTEROP_DIR}/cpp/observability.Dockerfile" \
    -t "${IMAGE}" "${INTEROP_DIR}/cpp"
else
  log "reusing existing image ${IMAGE}"
fi
