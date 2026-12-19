#!/usr/bin/env bash
# Builds grpc-go's interop client and server at GRPC_GO_VERSION into
# $INTEROP_CACHE/bin/go-interop-client and go-interop-server.
# Skips the build when both binaries for that version already exist.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

GO="${GO:-$(command -v go || echo "${HOME}/.nix-profile/bin/go")}"
[[ -x "${GO}" ]] || die "go not found; set GO=/path/to/go"

stamp="${INTEROP_BIN}/.go-${GRPC_GO_VERSION}"
if [[ -f "${stamp}" && -x "${INTEROP_BIN}/go-interop-client" && -x "${INTEROP_BIN}/go-interop-server" ]]; then
  log "grpc-go ${GRPC_GO_VERSION} interop binaries already built"
  exit 0
fi

src="${INTEROP_CACHE}/src/grpc-go-${GRPC_GO_VERSION}"
if [[ ! -d "${src}" ]]; then
  log "cloning grpc-go ${GRPC_GO_VERSION}"
  git clone -q --depth 1 --branch "${GRPC_GO_VERSION}" https://github.com/grpc/grpc-go "${src}"
fi

log "building grpc-go ${GRPC_GO_VERSION} interop client and server"
(cd "${src}" \
  && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-interop-client" ./interop/client \
  && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-interop-server" ./interop/server)
rm -f "${INTEROP_BIN}"/.go-*
touch "${stamp}"
log "grpc-go binaries: ${INTEROP_BIN}/go-interop-{client,server}"
