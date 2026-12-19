#!/usr/bin/env bash
# Re-vendors gRPC's interop and benchmark protos into interop/proto at
# GRPC_CPP_VERSION. Remember to update the tag and commit in
# interop/proto/README.md.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

dst="${INTEROP_DIR}/proto/grpc/testing"
mkdir -p "${dst}"
# The interop services, and the benchmark services C++'s qps driver talks to
# (benches/qps).
for f in test messages empty benchmark_service worker_service control stats payloads; do
  curl -fsSL -o "${dst}/${f}.proto" \
    "https://raw.githubusercontent.com/grpc/grpc/${GRPC_CPP_VERSION}/src/proto/grpc/testing/${f}.proto"
  # Make interop/proto the include root, as grpc/grpc-proto does.
  sed -i.bak 's#import "src/proto/grpc/testing/#import "grpc/testing/#' "${dst}/${f}.proto"
  rm -f "${dst}/${f}.proto.bak"
done
log "vendored protos from grpc/grpc ${GRPC_CPP_VERSION} into ${dst}"
