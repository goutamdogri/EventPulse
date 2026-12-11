# syntax=docker/dockerfile:1.7
# realtime-gateway image (Stage 9, cloud-readiness rule 7). Build from the repository root:
#   docker build -f services/realtime-gateway/Dockerfile -t eventpulse/realtime-gateway:dev .     (make gw-image)
# The build context is filtered by Dockerfile.dockerignore next to this file.
#
# Debian slim, not Alpine: @confluentinc/kafka-javascript ships a prebuilt librdkafka binding for glibc; on musl it
# would compile from source (toolchain in the image, slow builds).

ARG NODE_VERSION=24.21.0

FROM node:${NODE_VERSION}-bookworm-slim AS build
WORKDIR /repo
RUN corepack enable
# Manifests first: the dependency layer is cached until a package.json or the lockfile changes.
COPY pnpm-workspace.yaml pnpm-lock.yaml package.json ./
COPY packages/hashring/package.json packages/hashring/
COPY packages/kafka-config/package.json packages/kafka-config/
COPY packages/realtime-protocol/package.json packages/realtime-protocol/
COPY packages/realtime-ticket/package.json packages/realtime-ticket/
COPY packages/redis/package.json packages/redis/
COPY packages/schema/package.json packages/schema/
COPY packages/windowing/package.json packages/windowing/
COPY packages/rules/package.json packages/rules/
COPY services/realtime-gateway/package.json services/realtime-gateway/
RUN pnpm install --frozen-lockfile --filter @eventpulse/realtime-gateway...
COPY packages/hashring packages/hashring
COPY packages/kafka-config packages/kafka-config
COPY packages/realtime-protocol packages/realtime-protocol
COPY packages/realtime-ticket packages/realtime-ticket
COPY packages/redis packages/redis
COPY packages/schema packages/schema
COPY packages/windowing packages/windowing
COPY packages/rules packages/rules
COPY services/realtime-gateway services/realtime-gateway
RUN pnpm --filter @eventpulse/realtime-gateway build \
 && pnpm --filter @eventpulse/realtime-gateway deploy --prod --legacy /out

FROM node:${NODE_VERSION}-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
# SCHEMAS_DIR: the Avro schema files (aggregates.out for the data path, config.changed for revocation).
ENV NODE_ENV=production PORT=8120 SCHEMAS_DIR=/app/schemas
WORKDIR /app
COPY --from=build --chown=node:node /out ./
COPY --chown=node:node schemas ./schemas
USER node
EXPOSE 8120
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=3 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:'+(process.env.PORT||8120)+'/healthz').then(r=>process.exit(r.ok?0:1),()=>process.exit(1))"]
# tini as PID 1: forwards SIGTERM to node (graceful drain) and reaps zombies.
ENTRYPOINT ["/usr/bin/tini", "--"]
# NODE_OPTIONS (e.g. --max-old-space-size from the container memory limit) comes from the environment.
CMD ["node", "dist/main.js"]
