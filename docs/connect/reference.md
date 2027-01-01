# Local reference bridge

The testkit starts only the broker binary supplied by the operator. Both
endpoints bind to loopback on temporary ports inside one local Docker
container. The writer requires a durable receipt. A second session subscribes
to a snapshot, observes each change and checks the reconstructed table after
each broker kill. The reference workload uses one writer and one partition
in a fresh data directory. Its contiguous offsets are specific to this lab.

## Walkthrough

Use a clean checkout and a new results volume for each campaign. Run from the
repository root. The two builds use the repository toolchain and lockfiles.
All test traffic stays local. The volume holds the raw evidence and binaries.

```sh
docker run --rm --cpus=4 -v "$PWD:/src:ro" -v volts-reference-results:/lab \
  -e CARGO_TARGET_DIR=/target -e CONNECT_REVISION="$(git rev-parse HEAD)" \
  -w /src rust:1.92-slim sh -ec '
    cargo build --locked --release -p volts-broker
    cargo build --locked --release --manifest-path connect/Cargo.toml -p connect-testkit -p connect-control
    cargo test --locked --manifest-path connect/Cargo.toml -p connect-testkit
    mkdir /lab/campaign
    cd /lab/campaign
    cp /target/release/volts-broker /target/release/connect-admin /target/release/connect-testkit /target/release/check-reference /target/release/regression .
    export CONNECT_BROKER_BIN="$PWD/volts-broker"
    ./connect-testkit smoke 17 first
    ./connect-testkit smoke 17 second
    ./connect-testkit soak 17 soak
    ./regression screen
    ./check-reference . "$CONNECT_REVISION" screen
  '
```

Each smoke run covers 128 effects and three restarts. Stop after the second
smoke for a short walkthrough. Only a complete campaign can qualify. The
soak schedules four effects per second for an hour, kills the broker at
100 seed-derived boundaries and checks recovered values and cut on reopen.
Timeouts, lost or reordered effects, stale data and absent confirmations
fail the run. The runner writes the summary last. A missing report is an
incomplete run. Keep all rejected directories for inspection.

## Evidence

The raw effect stream pairs each independent observation with the receipt
offset and measured elapsed microseconds. The restart stream records the
ordinal, elapsed time and restart index. The checker reconstructs the
histogram, logical digest and restart schedule and verifies file and binary
hashes. Compare logical results across runs. Timing hashes will differ.

The regression runner uses the same unchanged broker and release build for
both arms. Four A/A pairs establish local variability. Six alternating pairs
compare two disabled launches, then six compare an absent supervisor with a
healthy idle supervisor. Each arm includes restart and snapshot time. The
screen flags any elapsed-time increase above the largest absolute A/A
difference. This is a local diagnostic rule, with no production capacity
claim. Review every pair in rounds.md and pairs.jsonl. The latency p99 is
descriptive for these small samples. Retain adverse runs.

## Disk pressure

Build the disk probe into a dedicated target volume, then execute with a
private 4 MiB tmpfs and no network. The probe refuses a different mount.
It leaves the first intent pending, forces a real failed write, releases
the pressure, reopens SQLite and checks the second ordinal on retry.

```sh
docker run --rm -v "$PWD:/src:ro" -v volts-probe-target:/target \
  -e CARGO_TARGET_DIR=/target -w /src/connect rust:1.92-slim \
  cargo build --locked -p connect-testkit --bin disk-probe
docker run --rm --network none --tmpfs /disk-lab:size=4m \
  -v volts-probe-target:/target:ro rust:1.92-slim /target/debug/disk-probe
```

The mock WebSocket peer and reply-cutting proxy run only in the test suite.
The controllable sink reorders confirmations and injects duplicates and
poison. See the [mixed-pressure campaign](q04.md) for the runtime bounds.
Stop the lab container to roll back. Preserve the volume and use a new
directory for another attempt.
