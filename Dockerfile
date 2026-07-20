FROM rust:1.91.1-slim-bookworm AS builder

WORKDIR /usr/src/emberlog
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 emberlog \
    && useradd --system --uid 10001 --gid emberlog --no-create-home emberlog \
    && mkdir --parents /var/lib/emberlog \
    && chown emberlog:emberlog /var/lib/emberlog

COPY --from=builder /usr/src/emberlog/target/release/emberlog /usr/local/bin/emberlog

ENV EMBERLOG_BIND=0.0.0.0:3100 \
    EMBERLOG_DATA_DIR=/var/lib/emberlog \
    RUST_LOG=emberlog=info,tower_http=info

USER emberlog:emberlog
VOLUME ["/var/lib/emberlog"]
EXPOSE 3100
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=10s --timeout=2s --start-period=3s --retries=3 \
    CMD curl --fail --silent --show-error http://127.0.0.1:3100/healthz >/dev/null || exit 1

ENTRYPOINT ["emberlog"]
CMD ["serve"]
