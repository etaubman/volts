# Live JSON SDK parity

Run from the repository root on Linux with Python 3.11+, Rust (repository toolchain), and the selected SDK toolchain. Use a virtual environment for Python. The first build needs access to dependency mirrors. No running server or credentials are required.

```sh
python3 -m pip install -r clients/conformance/requirements.txt
bash clients/conformance/run.sh typescript
```

Available targets are `typescript`, `python`, `java`, `csharp`, `go`, `c`, `cpp`, `react`.

**Pass** means every listed case ran through the public SDK session against an isolated broker. **Partial** means a subset passed. **Missing** means no passing evidence in this suite, including clients awaiting an adapter. This measures application access to frames, not the presence of a typed convenience method for each command. See the [capability guide](CLIENT_CAPABILITY_MATRIX.md) for other APIs.

| Feature and fixture names | TypeScript | Python | Java | C# | Go | C | C++ | React |
|---|---|---|---|---|---|---|---|---|
| Connect and token authentication · auth, auth-refusal | pass | pass | pass | pass | pass | pass | pass | pass |
| Write receipts and per-entry outcomes · publish, batch | pass | pass | pass | pass | pass | pass | pass | pass |
| SOW then live · snapshot | pass | pass | pass | pass | pass | pass | pass | pass |
| Rank and move · orderBy, sort, sort-array | pass | pass | pass | pass | pass | pass | pass | pass |
| Unknown viewport field · unknown-key | pass | pass | pass | pass | pass | pass | pass | pass |
| Exact feed · changes, commit-wake | pass | pass | pass | pass | pass | pass | pass | pass |
| Reconnect and named replay · bookmark | pass | pass | pass | pass | pass | pass | pass | pass |
| Repair on active session · resume | pass | pass | pass | pass | pass | pass | pass | pass |
| Mutation and whole PATCH rejection · patch, patch-atomic, patch-version | pass | pass | pass | pass | pass | pass | pass | pass |
| Structured refusals · auth-refusal, unknown-key, slow-refusal | pass | pass | pass | pass | pass | pass | pass | pass |
| Slow consumer · slow-policy, slow-refusal, pressure | pass | pass | pass | pass | pass | pass | pass | pass |

## Quickstarts

Use Python 3.12, JDK 17, .NET 8, Go 1.23, C11, C++17 and Node 22 for the full set. See [Python](../clients/python/README.md), [Java](../clients/java/README.md), [C#](../clients/csharp/README.md), [Go](../clients/go/README.md), [C](../clients/c/README.md), [C++](../clients/cpp/README.md) and [React](../clients/react/README.md).

For TypeScript, run the following from the repository root with a local broker listening on port 9000. A matching ACK prints the applied offset.

```sh
npm ci --prefix clients/typescript
npm run build --prefix clients/typescript
node clients/conformance/quickstart.mjs ws://127.0.0.1:9000/v1/ws
```

After building the eight adapters, run `python3 clients/conformance/quickstarts.py` to exercise every example on its own broker. Each run uses a fresh topic and a two-minute timeout per example. Install dependencies and build the broker before timing the examples.

## Private package verification

Install the pinned Python requirements above. Run `python3 clients/conformance/packages.py` followed by `(cd target/sdk-packages && sha256sum --check SHA256SUMS)`. The [PR workflow](../.github/workflows/sdk-conformance.yml) runs all adapters, examples and package checks for client or spec changes. The build compares two sets of files on the same Linux host and toolchains. It writes local artifacts only and retains existing package versions.

| SDK | Output under `target/sdk-packages` |
|---|---|
| Python | Wheel using the existing Python development version |
| Java | Maven layout under `maven/local/volts/volts-client` with a POM declaring Gson |
| C# | NuGet package with the .NET 8 assembly |
| Go | File proxy under `go/volts.local/client/@v` with module metadata, source zip and checksummed dependencies |
| C and C++ | Separate Linux development archives with headers and the shared library for the build architecture |
| TypeScript and React | npm tarballs with declarations and compiled modules |

## Contract and adapter rules

- [v1 lifecycle and commands](protocol.md) and the [error catalog](../spec/v1/errors.json) govern the JSON cases. Check request IDs and exact decimal strings. An undecodable operation rejects the entire PATCH. A publish BATCH has separate member outcomes.
- [Negotiation](../spec/dx/README.md) uses numeric versions in WELCOME.extensions. The changefeed runs once with ordinary polling and once with the broker's opt-in commit wake. Neither test assumes a latency budget.
- [Replay](protocol.md#bookmarks) opens a fresh connection, negotiates again and subscribes after the processed bookmark. RESUME operates on an existing subscription. There is no automatic retry of an uncertain write.
- [Slow consumers](protocol.md#slow-consumers) includes an actual queue overflow. The driver pauses only its own reader process, writes from a separate load generator, then checks the broker's disconnect refusal. Rebuild from a processed position after a gap.
- [Fixtures](../clients/fixtures/live.json) are ordered scenarios. Each owns a fresh broker. An open step replaces the named peer and supplies its test token. The adapter takes URL and token arguments, prints WELCOME or the refusal, then reads one line per step. Send a nonempty line as JSON. Return the next frame for each line, including empty reads. Print one JSON object per line, retaining error details. EOF closes the session. Only heartbeats and the pressure test's queued UPSERTs are drained. Expected objects are subsets, arrays have exact length and order, and scalar types are significant.

These checks cover the rows above. They do not qualify every optional extension, replicated failover, binary codecs or package distribution.
