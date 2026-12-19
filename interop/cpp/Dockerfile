# Builds gRPC C++'s interop_client and interop_server (test/cpp/interop),
# grpc_cli (test/cpp/util) for the health and reflection cases, and its
# benchmark driver and worker (qps_json_driver, qps_worker in test/cpp/qps),
# at a pinned tag with Bazel, and ships them in a small runtime image.
#
# Built by scripts/interop/build-cpp.sh, which passes the versions from
# interop/versions.env and tags the image grpc-compio-interop-cpp:<version>.
#
#   docker run --rm --network host grpc-compio-interop-cpp:<version> \
#     interop_server --port=10000
#   docker run --rm --network host grpc-compio-interop-cpp:<version> \
#     interop_client --server_port=10000 --test_case=empty_unary

FROM ubuntu:24.04 AS build

ARG GRPC_CPP_VERSION
ARG BAZELISK_VERSION
# Extra Bazel flags, such as `--jobs=4` on a shared or small machine.
ARG BAZEL_FLAGS=""
ARG TARGETARCH

ENV DEBIAN_FRONTEND=noninteractive
# gRPC's tools/bazel.rc sets CC=clang, so clang is required.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential clang ca-certificates curl git python3 python-is-python3 zip unzip \
 && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL -o /usr/local/bin/bazel \
      "https://github.com/bazelbuild/bazelisk/releases/download/${BAZELISK_VERSION}/bazelisk-linux-${TARGETARCH}" \
 && chmod +x /usr/local/bin/bazel

RUN git clone --depth 1 --branch "${GRPC_CPP_VERSION}" https://github.com/grpc/grpc /src/grpc
WORKDIR /src/grpc

# Bazel's output base sits in a cache mount so a rebuild after a Dockerfile
# change reuses the compiled actions. The binaries are copied out of the
# mount before the step ends.
RUN --mount=type=cache,target=/root/.cache/bazel \
    bazel build -c opt ${BAZEL_FLAGS} \
      //test/cpp/interop:interop_client \
      //test/cpp/interop:interop_server \
      //test/cpp/util:grpc_cli \
      //test/cpp/qps:qps_json_driver \
      //test/cpp/qps:qps_worker \
 && mkdir -p /out \
 && cp bazel-bin/test/cpp/interop/interop_client bazel-bin/test/cpp/interop/interop_server \
       bazel-bin/test/cpp/util/grpc_cli \
       bazel-bin/test/cpp/qps/qps_json_driver bazel-bin/test/cpp/qps/qps_worker /out/

FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
ARG GRPC_CPP_VERSION
LABEL org.opencontainers.image.title="grpc-compio interop: gRPC C++ ${GRPC_CPP_VERSION}" \
      org.opencontainers.image.source="https://github.com/mattisonchao/grpc-compio"
