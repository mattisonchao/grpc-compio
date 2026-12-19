# Builds grpc-dotnet's interop client (testassets/InteropTestsClient) and
# server (testassets/InteropTestsWebsite, on Kestrel) at a pinned tag, for
# the HTTP/3 interop. Kestrel and HttpClient run HTTP/3 on MsQuic, so the
# runtime image installs libmsquic.
#
# Built by scripts/interop/build-dotnet.sh, which passes the versions from
# interop/versions.env and tags the image grpc-compio-interop-dotnet:<version>.
#
#   docker run --rm --network host grpc-compio-interop-dotnet:<version> \
#     server --port=10000 --port_http3=10000 --use_tls=true
#   docker run --rm --network host grpc-compio-interop-dotnet:<version> \
#     client --server_port=10000 --use_tls=true --use_http3=true --test_case=large_unary

ARG DOTNET_VERSION=10.0

FROM mcr.microsoft.com/dotnet/sdk:${DOTNET_VERSION} AS build
ARG GRPC_DOTNET_VERSION
RUN git clone -c advice.detachedHead=false --depth 1 --branch "${GRPC_DOTNET_VERSION}" \
      https://github.com/grpc/grpc-dotnet /src/grpc-dotnet
WORKDIR /src/grpc-dotnet
RUN --mount=type=cache,target=/root/.nuget/packages \
    dotnet publish testassets/InteropTestsClient -c Release -f net10.0 -p:LatestFramework=true -o /out/client \
 && dotnet publish testassets/InteropTestsWebsite -c Release -f net10.0 -p:LatestFramework=true -o /out/server

FROM mcr.microsoft.com/dotnet/aspnet:${DOTNET_VERSION}
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && . /etc/os-release \
 && curl -fsSL -o /tmp/ms.deb "https://packages.microsoft.com/config/ubuntu/${VERSION_ID}/packages-microsoft-prod.deb" \
 && dpkg -i /tmp/ms.deb && rm /tmp/ms.deb \
 && apt-get update \
 && apt-get install -y --no-install-recommends libmsquic \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /app/
# Each side reads Certs/ next to it, relative to its working directory.
RUN printf '#!/bin/sh\ncd /app/client && exec dotnet InteropTestsClient.dll "$@"\n' > /usr/local/bin/client \
 && printf '#!/bin/sh\ncd /app/server && exec dotnet InteropTestsWebsite.dll "$@"\n' > /usr/local/bin/server \
 && chmod +x /usr/local/bin/client /usr/local/bin/server
ARG GRPC_DOTNET_VERSION
LABEL org.opencontainers.image.title="grpc-compio interop: grpc-dotnet ${GRPC_DOTNET_VERSION}" \
      org.opencontainers.image.source="https://github.com/mattisonchao/grpc-compio"
