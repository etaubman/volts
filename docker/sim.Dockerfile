FROM rust:1.88.0-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p volts-sim

FROM debian:bookworm-slim
COPY --chmod=0644 LICENSE /LICENSE
COPY --from=build /src/target/release/volts-sim /usr/local/bin/volts-sim
USER nobody
ENV VOLTS_BROKER_WS=ws://broker:9000/v1/ws
ENV VOLTS_SIM_SEED=42
ENV VOLTS_SIM_RATE=2000
ENTRYPOINT ["/bin/sh", "-c", "exec volts-sim --seed \"$VOLTS_SIM_SEED\" stream --url \"$VOLTS_BROKER_WS\" --rate \"$VOLTS_SIM_RATE\" --events 100000000"]
