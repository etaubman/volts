# Columnar transfer v1

The optional nested workspace crate `connect-columnar` writes Arrow IPC and
Parquet 54.3.1 for a single generation and snapshot offset. It shares the
CLI export projection of UTF-8 order key and signed 64-bit quantity. Its test
reuses the ordered A, B and deleted C trade fixture from the CLI source.
Unsigned 64-bit IDs and signed quantities stay integers end to end. A null
quantity with delete=false is a live null. A delete has no quantity. The desk
dictionary is local to each segment and must be replaced on every file change.

## Publication

Call Stage::build with a new private Linux directory on a single filesystem.
One writer owns this directory. The input byte limit counts each row structure
and its string capacities. Allocation overhead, spare vector slots, codec
scratch space and output buffers are additional. The metrics report peak
accounted input, Arrow batch size, conversion time and spill time separately.
Spill includes file encoding, synchronization and hashing.

Use Stage::required to enumerate an IPC completion per segment and a Parquet
completion per row group. Acknowledge only completed transfers. Duplicate
receipts are idempotent. A different cut, group or hash fails the join.
Publish rechecks both file hashes, footers, segment positions and row counts.
The manifest becomes visible by an exclusive hard link after file sync. Extra
named manifests use the same immutable inputs and run the checks again.
A failed build or publication may leave staging files. Retain validated files
and inventory unreferenced files before rollback or cleanup.

Cursor::open takes a matching cut, a zero-based next row ordinal, optional
projected column indices and shared usage counters. Resume from the last
downstream-confirmed row plus one. Keep event IDs separate from row ordinals.
Advance borrows a batch. Cancellation consumes the cursor and synchronously
drops its native buffers and pin. The caller owns any Arrow arrays it cloned.
Storage must be trusted and protected against concurrent modification.

## Local checks

From the repository root use a fresh results directory and Docker volumes.
The independent verifier runs without networking and mounts its inputs read-only.

```sh
docker run --rm -v "$PWD:/src:ro" -v volts-f09-files:/files \
  -e CARGO_TARGET_DIR=/target -w /src/connect rust:1.92-slim sh -ec '
    cargo test --locked -p connect-columnar
    cargo run --locked -p connect-columnar --bin columnar-fixture -- /files/fixture
  '
docker run --rm -v volts-f09-py:/deps python:3.12-slim python -m pip install \
  --no-cache-dir --only-binary=:all: --target /deps pyarrow==19.0.1
docker run --rm --network none -e PYTHONPATH=/deps -v volts-f09-py:/deps:ro \
  -v volts-f09-files:/files:ro -v "$PWD/connect/crates/columnar/tests:/tests:ro" \
  python:3.12-slim python /tests/cross_read.py /files/fixture
```

The fixture creates empty and million-row snapshots with a hot key, nulls,
deletes, dictionary changes and values near both signed limits. The separate
Python implementation checks every row in order in both formats, independently
projects two columns, and checks hashes, footer metadata and row group counts.
The Rust suite exercises delayed completion, resume, cancellation, duplicate
receipts, oversized rows and corruption before publication. No performance
tier is implied by these correctness checks.
