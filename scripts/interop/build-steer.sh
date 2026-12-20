#!/usr/bin/env bash
# Builds the steering interop clients of grpc-java and @grpc/grpc-js
# (interop/java, interop/node) as Docker images, at GRPC_JAVA_VERSION and
# GRPC_JS_VERSION: grpc-compio-interop-java:<version> and
# grpc-compio-interop-node:<version>. grpc-go's steering client is built by
# build-go.sh. Docker caches the layers, so a rebuild after an edit to a
# client is quick.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

command -v docker >/dev/null || die "docker not found"
log "building grpc-java ${GRPC_JAVA_VERSION}'s steering client"
docker build -q -t "grpc-compio-interop-java:${GRPC_JAVA_VERSION}" \
  --build-arg GRPC_JAVA_VERSION="${GRPC_JAVA_VERSION}" "${INTEROP_DIR}/java" >/dev/null
log "building @grpc/grpc-js ${GRPC_JS_VERSION}'s steering client"
docker build -q -t "grpc-compio-interop-node:${GRPC_JS_VERSION}" \
  --build-arg GRPC_JS_VERSION="${GRPC_JS_VERSION}" "${INTEROP_DIR}/node" >/dev/null
log "steering clients: grpc-compio-interop-java:${GRPC_JAVA_VERSION}, grpc-compio-interop-node:${GRPC_JS_VERSION}"
