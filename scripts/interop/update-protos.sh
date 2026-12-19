#!/usr/bin/env bash
# Re-vendors gRPC's interop protos into interop/proto at GRPC_CPP_VERSION.
# Remember to update the tag and commit in interop/proto/README.md.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

dst="${INTEROP_DIR}/proto/grpc/testing"
mkdir -p "${dst}"
for f in test messages empty; do
  curl -fsSL -o "${dst}/${f}.proto" \
    "https://raw.githubusercontent.com/grpc/grpc/${GRPC_CPP_VERSION}/src/proto/grpc/testing/${f}.proto"
done
# Make interop/proto the include root, as grpc/grpc-proto does.
sed -i.bak 's#import "src/proto/grpc/testing/#import "grpc/testing/#' "${dst}/test.proto"
rm -f "${dst}/test.proto.bak"
log "vendored protos from grpc/grpc ${GRPC_CPP_VERSION} into ${dst}"
