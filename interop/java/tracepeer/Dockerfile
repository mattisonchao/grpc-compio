# Builds our trace propagation peer (interop/java/tracepeer/CompioTracePeer.java)
# inside a pinned grpc-java checkout's interop-testing module, so it uses
# that version's OpenTelemetry module, and ships it with the module's
# runtime classpath.
#
# Built by scripts/interop/build-java-tracepeer.sh, which passes GRPC_JAVA_VERSION from
# interop/versions.env (without the "v") and tags the image
# grpc-compio-interop-java-tracepeer:<version>.
#
#   docker run --rm --network host grpc-compio-interop-java-tracepeer:<version> \
#     server --port=10000 --propagator=w3c --spans=/tmp/spans.jsonl

FROM eclipse-temurin:21-jdk AS build

ARG GRPC_JAVA_VERSION
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
RUN git clone -q --depth 1 --branch "v${GRPC_JAVA_VERSION}" https://github.com/grpc/grpc-java /src
COPY CompioTracePeer.java /src/interop-testing/src/main/java/io/grpc/testing/integration/
WORKDIR /src
# The checked-in generated gRPC code; no Android projects.
RUN ./gradlew --no-daemon -q --max-workers=4 -PskipCodegen=true -PskipAndroid=true :grpc-interop-testing:installDist

FROM eclipse-temurin:21-jre
COPY --from=build /src/interop-testing/build/install/grpc-interop-testing/lib /opt/peer/lib
ENTRYPOINT ["java", "-cp", "/opt/peer/lib/*", "io.grpc.testing.integration.CompioTracePeer"]
