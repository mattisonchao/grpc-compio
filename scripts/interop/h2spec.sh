#!/usr/bin/env bash
# Runs h2spec --strict against a grpc-compio server and fails on any failing
# case:
#
#   scripts/interop/h2spec.sh 127.0.0.1 10999
#
# Every case runs except generic/2/2 and generic/2/3, which no gRPC server
# passes. They send a request that isn't gRPC (GET / with END_STREAM) and wait
# for a DATA frame. A gRPC server refuses that request trailers-only, a single
# HEADERS frame with END_STREAM and no DATA. gRPC C++ answers the same way and
# fails both cases too; grpc-compio follows C++.
#
# The rest pass because, like gRPC C++, the server answers a malformed
# request only after a pause (its "tarpit", 100 ms to 1 s): a bad frame
# h2spec sends on that stream meanwhile gets the stream error RFC 9113
# requires. See skills/reference/compatibility.md, "Malformed requests on
# the server".
set -euo pipefail
host="${1:-127.0.0.1}"
port="${2:-10999}"
h2spec="$("$(dirname "$0")/fetch-h2spec.sh")"

# h2spec runs a group whole when it is named, and only the named cases of a
# group when they are: so generic/2 is listed case by case.
sections=(
  generic/1
  generic/2/1 generic/2/4 generic/2/5
  generic/3 generic/4 generic/5
  http2
  hpack
)
exec "${h2spec}" -h "${host}" -p "${port}" --strict -o 2 "${sections[@]}"
