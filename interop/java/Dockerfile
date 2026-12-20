# grpc-java's steering interop client (steer/Steer.java) with its pinned
# dependencies, run with Java's single-file source launcher. Built by
# scripts/interop/build-java.sh, tagged grpc-compio-interop-java:<version>.
FROM maven:3.9-eclipse-temurin-21
ARG GRPC_JAVA_VERSION
ENV GRPC_JAVA_VERSION=${GRPC_JAVA_VERSION}
WORKDIR /app
COPY steer/pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DoutputDirectory=/app/deps -DincludeScope=runtime
COPY steer/Steer.java .
# Compile once at build time, so a run doesn't.
RUN mkdir classes && javac -d classes -cp 'deps/*' Steer.java
ENTRYPOINT ["java", "-cp", "/app/classes:/app/deps/*", "Steer"]
