#!/usr/bin/env bash
# Builds what the xDS interop cases need: grpc-compio's xds-interop tool
# (control plane, backend, stats) and grpc-go's xDS interop client and
# server at GRPC_GO_VERSION, into $INTEROP_CACHE/bin/go-xds-{client,server}.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

GO="${GO:-$(command -v go || echo "${HOME}/.nix-profile/bin/go")}"
[[ -x "${GO}" ]] || die "go not found; set GO=/path/to/go"

log "building grpc-compio xds-interop"
# CARGO_PREFIX runs cargo through a wrapper (a shared build slot, say).
(cd "${INTEROP_ROOT}" && ${CARGO_PREFIX:-} cargo build --release -p grpc-compio-xds-interop)

stamp="${INTEROP_BIN}/.go-xds-${GRPC_GO_VERSION}"
if [[ -f "${stamp}" && -x "${INTEROP_BIN}/go-xds-client" && -x "${INTEROP_BIN}/go-xds-server" ]]; then
  log "grpc-go ${GRPC_GO_VERSION} xDS interop binaries already built"
  exit 0
fi
src="${INTEROP_CACHE}/src/grpc-go-${GRPC_GO_VERSION}"
if [[ ! -d "${src}" ]]; then
  log "cloning grpc-go ${GRPC_GO_VERSION}"
  git clone -q --depth 1 --branch "${GRPC_GO_VERSION}" https://github.com/grpc/grpc-go "${src}"
fi
log "building grpc-go ${GRPC_GO_VERSION} xDS interop client and server"
(cd "${src}/interop/xds" \
  && CGO_ENABLED=0 GOFLAGS=-mod=mod "${GO}" build -trimpath -o "${INTEROP_BIN}/go-xds-client" ./client \
  && CGO_ENABLED=0 GOFLAGS=-mod=mod "${GO}" build -trimpath -o "${INTEROP_BIN}/go-xds-server" ./server)
rm -f "${INTEROP_BIN}"/.go-xds-*
touch "${stamp}"
log "grpc-go xDS binaries: ${INTEROP_BIN}/go-xds-{client,server}"
