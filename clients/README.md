# Volts client SDKs

Seven language bindings connect to the same `flux.json.v1` WebSocket API. Pick a package under this directory, or read the [per-language capability matrix](../docs/CLIENT_CAPABILITY_MATRIX.md) before choosing.

| Language | Path | Session tier |
|---|---|---|
| Rust | [crates/volts-client](../crates/volts-client/README.md) | Full (failover, bookmarks, pipeline) |
| TypeScript | [typescript](typescript/README.md) | Full (multiplexed waits, reducers) |
| Python | [python](python/README.md) | Full (background reader, `rid`/`sid` dispatch) |
| C | [c](c/README.md) | Decode + blocking FFI session |
| C++ | [cpp](cpp/README.md) | C++ wrapper over C session |
| Java | [java](java/README.md) | Wire fixture + example session |
| C# | [csharp](csharp/README.md) | Wire fixture + example session |

Run every live example from the repository root:

```sh
./examples/run --list
./scripts/test-sdks.sh
```

Python and TypeScript also ship focused unit tests in their package directories; native C/C++/Java/C# tests live beside each client. See the matrix for exact commands.