FROM rust:1.92-slim AS build
WORKDIR /src
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY crates/volts-types crates/volts-types
COPY crates/volts-instrument crates/volts-instrument
COPY crates/volts-protocol crates/volts-protocol
COPY connect/Cargo.lock connect/Cargo.toml connect/
COPY connect/crates connect/crates
COPY connect/cli connect/cli
COPY connect/testkit connect/testkit
RUN cargo build --manifest-path connect/Cargo.toml --locked --release -p connect-control --bin connect-admin

FROM debian:trixie-slim
RUN install -d -m 0700 -o 65532 -g 65532 /state
COPY --from=build /src/connect/target/release/connect-admin /usr/local/bin/connect-admin
COPY LICENSE /usr/share/doc/connect-admin/LICENSE
COPY connect/deploy/admin.json /etc/connect/admin.json
COPY connect/deploy/check-isolation.sh /usr/local/bin/check-isolation.sh
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/connect-admin"]
CMD ["serve", "/etc/connect/admin.json"]
