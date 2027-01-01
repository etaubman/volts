FROM rust:1.88-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --manifest-path connect/Cargo.toml --locked --release -p connect-control --bin connect-admin

FROM debian:bookworm-slim
RUN useradd --system --uid 65532 --home /nonexistent --shell /usr/sbin/nologin connect
COPY --from=build /src/connect/target/release/connect-admin /usr/local/bin/connect-admin
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/connect-admin"]
CMD ["status"]
