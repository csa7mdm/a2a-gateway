# syntax=docker/dockerfile:1
FROM rust:1.88-slim AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --features langextract-agent --bins

FROM debian:bookworm-slim
RUN useradd --system --home /nonexistent --shell /usr/sbin/nologin a2a \
    && mkdir -p /var/log/a2a-gateway \
    && chown a2a:a2a /var/log/a2a-gateway
COPY --from=builder /build/target/release/a2a-gateway /usr/local/bin/a2a-gateway
COPY --from=builder /build/target/release/langextract-agent /usr/local/bin/langextract-agent
USER a2a
ENTRYPOINT ["a2a-gateway"]
