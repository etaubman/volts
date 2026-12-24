FROM rust:1.88.0-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p volts-broker --bin volts-broker

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --chmod=0644 LICENSE /LICENSE
COPY --from=build /src/target/release/volts-broker /usr/local/bin/volts-broker
USER nobody
EXPOSE 9000 9100
ENTRYPOINT ["/usr/local/bin/volts-broker", "--ws-bind", "0.0.0.0:9000", "--admin-bind", "0.0.0.0:9100"]
