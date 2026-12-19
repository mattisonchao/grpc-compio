# Builds gRPC C++'s observability interop client and xDS interop server
# (test/cpp/interop) at a pinned tag with Bazel. Both record gRFC A66
# metrics with gRPC's OpenTelemetry plugin and export them to Prometheus:
# the client with --enable_otel_plugin, the server with
# --enable_csm_observability. scripts/interop/obs.sh compares them with
# grpc-compio's.
#
# Built by scripts/interop/build-cpp-observability.sh, tagged
# grpc-compio-interop-cpp-observability:<version>. The Bazel output base uses
# the same cache mount as interop/cpp/Dockerfile, so shared actions are
# reused.

FROM ubuntu:24.04 AS build

ARG GRPC_CPP_VERSION
ARG BAZELISK_VERSION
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

# The client is built with -c fastbuild: built with -c opt, its Prometheus
# exporter starts, then stops serving within a second and never exports a
# metric (observed). The server exports fine built with -c opt.
RUN --mount=type=cache,target=/root/.cache/bazel \
    mkdir -p /out \
 && bazel build -c fastbuild //test/cpp/interop:observability_interop_client \
 && cp bazel-bin/test/cpp/interop/observability_interop_client /out/ \
 && bazel build -c opt //test/cpp/interop:xds_interop_server \
 && cp bazel-bin/test/cpp/interop/xds_interop_server /out/

FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
ARG GRPC_CPP_VERSION
LABEL org.opencontainers.image.title="grpc-compio interop: gRPC C++ ${GRPC_CPP_VERSION} observability client and xDS server" \
      org.opencontainers.image.source="https://github.com/mattisonchao/grpc-compio"
