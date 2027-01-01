# Private worker protocol v1

The Linux worker kit uses a generated bidirectional gRPC stream over a Unix
socket. Both processes run with the same dedicated UID in a private mode
0700 directory. Do not share that UID or directory with other tenants.
There is no TCP listener. The Rust endpoint checks kernel peer credentials
and the configured principal and schema. The private directory is the trust
boundary. Use separate processes and vendor classpaths per provider.

## State and replay

Create a Task for a single route shard and a durable SQLite path. Enqueue
stable event IDs and their immutable bytes before dispatch. Divergent reuse
fails. A successful hello increments the persisted epoch. The server rejects
different majors, missing required capabilities, unexpected operations,
expired epochs and schema changes. It intersects minor versions and ignores
unknown optional fields. The lab uses protocol minors zero and one.

A worker sends a monotone heartbeat and grants a credit for one record and
at most 65,536 payload bytes. The supervisor persists sent state before
returning a record. Each settlement must match the current epoch, ID and
ordinal. An exact confirmation advances the SQLite prefix. The checkpoint
exchange must complete before new work or drain. If either process exits
between confirmation and checkpoint acknowledgement, the first credit on
reconnect returns the outstanding checkpoint without reapplying the effect.
The worker must durably store the ordinal before replying and tolerate
a repeated checkpoint. The supervisor records its acknowledgement separately
from the confirmed prefix. A final drain handshake closes
the task. The response queue holds two messages. A ten-second idle or
blocked stream is disconnected. The sample Java process uses a bounded
60-second invocation and owns all provider handles.

A new stream may repeat a sent record only for a task configured as
replay-safe whose worker also advertises idempotence. Otherwise a lost
outcome requires reconciliation. An explicit uncertain outcome blocks
automatic retry in either mode. Keep the original journal, verify the
external effect by stable ID and do not clear or edit the prefix to force
a retry. Stop and retain the shard for manual recovery when proof is
unavailable. Drain and restart with a compatible binary under a new epoch
to roll back. Keep the schema ID and replay policy pinned.

## Local lab

Run from the root on Linux x86-64 Docker. The Rust build uses vendored
protoc and Maven generates Java stubs from the same file. The test provider
uses an immutable file per ID. ServiceLoader discovers WorkerPlugin
implementations. The worker entry point takes socket path, principal,
schema, provider name and optional JAR paths in that order.

```sh
docker run --rm -v "$PWD:/src:ro" -v volts-worker-sock:/worker \
  -w /src/connect -e CARGO_TARGET_DIR=/target rust:1.92-slim sh -ec '
    cargo test --locked -p connect-worker
    cargo build --locked -p connect-worker
    cp /target/debug/worker-lab /worker/worker-lab
  '
docker run --rm --cpus=2 --memory=512m -v "$PWD:/src:ro" \
  -v volts-worker-sock:/worker -w /src/connect/workers/jvm \
  maven:3.9-eclipse-temurin-17 bash -ec '
    mvn -q -B -Doutput=/tmp/kit -Dmdep.outputFile=/tmp/kit/cp compile dependency:build-classpath
    bash exercise.sh
  '
```

The harness kills either process before credit or after a durable external
effect, interrupts each process again at the final checkpoint, and stalls
stdout through an unread FIFO. At the checkpoint boundary the last provider
effect exists while the worker's saved ordinal is still 15. Every recovery checks the
sixteen unique files and values, worker checkpoint and supervisor prefix.
Heap is limited to 96 MiB and direct buffers to 32 MiB. The synthetic worker
uses no vendor account. Provider compatibility and adapter delivery guarantees
require their own qualification runs.
