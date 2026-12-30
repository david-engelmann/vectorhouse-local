FROM rust:1.95-bookworm AS builder
WORKDIR /usr/src/vectorhouse-local

RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY . .
RUN cargo build --release --locked --bin vectorhoused

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m vectorhouse

COPY --from=builder /usr/src/vectorhouse-local/target/release/vectorhoused /usr/local/bin/vectorhoused
USER vectorhouse
WORKDIR /var/lib/vectorhouse
EXPOSE 8084
ENTRYPOINT ["vectorhoused"]
CMD ["serve", "--bind", "0.0.0.0:8084", "--data-dir", "/var/lib/vectorhouse/data"]
