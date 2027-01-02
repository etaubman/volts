# Volts client SDKs

See the [live JSON matrix](../docs/SDK_CONFORMANCE.md) for the shared cases, per-SDK commands and private builds. The [React hooks](react/README.md) use the TypeScript session.

Eight language bindings connect to the same `flux.json.v1` WebSocket API. Pick a package under this directory, or read the [per-language capability matrix](../docs/CLIENT_CAPABILITY_MATRIX.md) before choosing.

| Language | Path | Session tier |
|---|---|---|
| Rust | [crates/volts-client](../crates/volts-client/README.md) | Full (failover, bookmarks, pipeline) |
| TypeScript | [typescript](typescript/README.md) | Full (multiplexed waits, reducers) |
| Python | [python](python/README.md) | Full (background reader, `rid`/`sid` dispatch) |
| C | [c](c/README.md) | Decode + blocking FFI session |
| C++ | [cpp](cpp/README.md) | C++ wrapper over C session |
| Java | [java](java/README.md) | Blocking and asynchronous sessions |
| C# | [csharp](csharp/README.md) | Async reads and ordered JSON frames |
| Go | [go](go/) | Typed reads and dedicated JSON streams |

For experimental SBE and Protobuf transport, use the separate [Rust and Java clients](../docs/CLIENT_CAPABILITY_MATRIX.md#experimental-sbe-and-protobuf). TypeScript decodes the sample business records offline. The [native interoperability test](../spec/sbe/v1/README.md#clients-and-verification) runs against a disposable broker.

Run the JSON examples from the repository root.

```sh
./examples/run --list
./scripts/test-sdks.sh
```

Python and TypeScript also ship focused unit tests in their package directories; native C/C++/Java/C# tests live beside each client. See the matrix for exact commands.
