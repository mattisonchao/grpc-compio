#!/usr/bin/env bash
# Builds our trace propagation peer against grpc-java (interop/java/tracepeer)
# into a Docker image, grpc-compio-interop-java-tracepeer:<GRPC_JAVA_VERSION>,
# and writes a
# wrapper, $INTEROP_CACHE/bin/java-tracepeer, that runs it like a local
# binary for tracing.sh (--network host; the cache directory is mounted at
# the same path, so --spans files under it land on the host). An existing
# image is reused; pass --rebuild to build anyway.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

IMAGE="${JAVA_TRACEPEER_IMAGE:-grpc-compio-interop-java-tracepeer:${GRPC_JAVA_VERSION}}"

if [[ "${1:-}" == "--rebuild" ]] || ! docker image inspect "${IMAGE}" >/dev/null 2>&1; then
  log "building ${IMAGE} (grpc-java ${GRPC_JAVA_VERSION}, Gradle)"
  DOCKER_BUILDKIT=1 docker build \
    --build-arg "GRPC_JAVA_VERSION=${GRPC_JAVA_VERSION}" \
    -t "${IMAGE}" "${INTEROP_DIR}/java/tracepeer"
else
  log "reusing existing image ${IMAGE}"
fi

wrapper="${INTEROP_BIN}/java-tracepeer"
cat > "${wrapper}" <<WRAP
#!/usr/bin/env bash
# Runs grpc-java's trace propagation peer from ${IMAGE}.
exec docker run --rm --init --network host --user "\$(id -u):\$(id -g)" \\
  -v "${INTEROP_CACHE}:${INTEROP_CACHE}" "${IMAGE}" "\$@"
WRAP
chmod +x "${wrapper}"
log "grpc-java wrapper: ${wrapper}"
