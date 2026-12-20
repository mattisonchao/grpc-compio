#!/usr/bin/env bash
# Builds grpc-go's interop client and server at GRPC_GO_VERSION into
# $INTEROP_CACHE/bin/go-interop-client and go-interop-server (and its
# fake_grpclb balancer into go-fake-grpclb), our health and reflection
# peer (interop/go/introspect) into go-introspect, our rich error details
# peer (interop/go/richerror) into go-richerror, our trace propagation
# peer (interop/go/tracepeer) into go-tracepeer, and our
# CONNECT proxy (interop/go/connect-proxy) into go-connect-proxy, and the
# HTTP/3 peer on connect-go and quic-go (interop/go/connect-h3, its own
# module, pinned by its go.mod) into connect-h3, and the steering interop
# client (interop/go/steer) into go-steer-client.
# Skips the interop binaries when they exist for that version; the peer is
# small and always rebuilt, so edits to it take effect.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

GO="${GO:-$(command -v go || echo "${HOME}/.nix-profile/bin/go")}"
[[ -x "${GO}" ]] || die "go not found; set GO=/path/to/go"

src="${INTEROP_CACHE}/src/grpc-go-${GRPC_GO_VERSION}"
if [[ ! -d "${src}" ]]; then
  log "cloning grpc-go ${GRPC_GO_VERSION}"
  git clone -q --depth 1 --branch "${GRPC_GO_VERSION}" https://github.com/grpc/grpc-go "${src}"
fi

stamp="${INTEROP_BIN}/.go-${GRPC_GO_VERSION}"
if [[ -f "${stamp}" && -x "${INTEROP_BIN}/go-interop-client" && -x "${INTEROP_BIN}/go-interop-server" && -x "${INTEROP_BIN}/go-fake-grpclb" ]]; then
  log "grpc-go ${GRPC_GO_VERSION} interop binaries already built"
else
  log "building grpc-go ${GRPC_GO_VERSION} interop client and server"
  (cd "${src}" \
    && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-interop-client" ./interop/client \
    && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-interop-server" ./interop/server \
    && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-fake-grpclb" ./interop/fake_grpclb)
  rm -f "${INTEROP_BIN}"/.go-*
  touch "${stamp}"
fi

# Built inside the grpc-go tree, so it uses that version's packages.
log "building the health and reflection peer against grpc-go ${GRPC_GO_VERSION}"
mkdir -p "${src}/interop/compio_introspect"
cp "${INTEROP_DIR}/go/introspect/main.go" "${src}/interop/compio_introspect/main.go"
(cd "${src}" && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-introspect" ./interop/compio_introspect)

log "building the rich error details peer against grpc-go ${GRPC_GO_VERSION}"
mkdir -p "${src}/interop/compio_richerror"
cp "${INTEROP_DIR}/go/richerror/main.go" "${src}/interop/compio_richerror/main.go"
(cd "${src}" && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-richerror" ./interop/compio_richerror)

log "building the steering client against grpc-go ${GRPC_GO_VERSION}"
mkdir -p "${src}/interop/compio_steer"
cp "${INTEROP_DIR}/go/steer/main.go" "${src}/interop/compio_steer/main.go"
(cd "${src}" && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-steer-client" ./interop/compio_steer)

# Our CONNECT proxy for proxy.sh: standard library only, so it builds on
# its own, outside any module.
log "building the CONNECT proxy"
CGO_ENABLED=0 GO111MODULE=off "${GO}" build -trimpath -o "${INTEROP_BIN}/go-connect-proxy" \
  "${INTEROP_DIR}/go/connect-proxy/main.go"
log "building the connect-go HTTP/3 peer"
(cd "${INTEROP_DIR}/go/connect-h3" && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/connect-h3" .)

# Our trace propagation peer for tracing.sh, built inside the grpc-go
# tree so it uses that version's OpenTelemetry plugin.
log "building the trace propagation peer against grpc-go ${GRPC_GO_VERSION}"
mkdir -p "${src}/interop/compio_tracepeer"
cp "${INTEROP_DIR}/go/tracepeer/main.go" "${src}/interop/compio_tracepeer/main.go"
(cd "${src}" && CGO_ENABLED=0 "${GO}" build -trimpath -o "${INTEROP_BIN}/go-tracepeer" ./interop/compio_tracepeer)

log "grpc-go binaries: ${INTEROP_BIN}/go-interop-{client,server}, go-introspect, go-richerror, go-tracepeer, go-connect-proxy, go-steer-client, connect-h3"
