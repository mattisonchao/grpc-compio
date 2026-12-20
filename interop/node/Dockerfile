# grpc-js's steering interop client (steer/steer.js) with a pinned
# @grpc/grpc-js. Built by scripts/interop/build-node.sh, tagged
# grpc-compio-interop-node:<version>.
FROM node:22-slim
ARG GRPC_JS_VERSION
WORKDIR /app
RUN npm init -y >/dev/null && npm install --no-audit --no-fund "@grpc/grpc-js@${GRPC_JS_VERSION}"
COPY steer/steer.js .
ENTRYPOINT ["node", "/app/steer.js"]
