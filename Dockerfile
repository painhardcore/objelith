# syntax=docker/dockerfile:1
# objelith: S3 on 9000, the web console on 9001, data in /data.
#   docker build -t objelith .
#   docker run -d -p 9000:9000 -p 9001:9001 -e OBJELITH_ACCESS_KEY=admin \
#     -e OBJELITH_SECRET_KEY=change-me-long-secret -v objelith-data:/data objelith
# Every setting is an OBJELITH_* environment variable.

FROM oven/bun:1 AS console
WORKDIR /console
COPY console/package.json console/bun.lock ./
RUN bun install --frozen-lockfile
COPY console ./
RUN bun run build

FROM rust:1-slim-bookworm AS build
# aws-lc-sys, under rustls, builds with cmake.
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src src
COPY --from=console /console/dist console/dist
COPY docker/third-party-licenses.sh ./
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/objelith /objelith \
    && ./third-party-licenses.sh > /THIRD-PARTY-LICENSES

FROM debian:bookworm-slim
# CA certificates for outgoing TLS: webhooks, Kafka, NATS, replication and import sources.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /objelith /usr/local/bin/objelith
COPY LICENSE NOTICE /usr/share/doc/objelith/
COPY --from=build /THIRD-PARTY-LICENSES /usr/share/doc/objelith/
COPY --from=console /console/dist/licenses.md /usr/share/doc/objelith/CONSOLE-THIRD-PARTY-LICENSES.md
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
ENV OBJELITH_LISTEN=0.0.0.0:9000 \
    OBJELITH_CONSOLE_LISTEN=0.0.0.0:9001
# Runs as root, as Silo's and MinIO's images do, so any volume or host directory works as a
# disk; `--user` runs it as another user whose disks are writable to it.
VOLUME /data
EXPOSE 9000 9001
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s \
    CMD ["objelith", "admin", "health"]
ENTRYPOINT ["entrypoint.sh"]
CMD ["/data"]
