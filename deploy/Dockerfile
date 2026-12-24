# Multi-stage hardened image for R4 broker + CLI (F11.2)
FROM rust:1.88-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p volts-broker -p volts-cli

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m volts
COPY --chmod=0644 LICENSE /LICENSE
COPY --from=builder /src/target/release/volts-broker /usr/local/bin/volts-broker
COPY --from=builder /src/target/release/volts-cli /usr/local/bin/volts-cli
USER volts
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/volts-broker"]
CMD ["--profile", "prod", "--ws-bind", "0.0.0.0:8080"]
