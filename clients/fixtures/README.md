# Client wire fixtures (P02)

Independent `flux.bin.v1` golden frames for C, C++, Java, and C# bindings. Bytes are produced only by `generate.py` from the wire layout in `spec/v1` / the 40-byte header definition—never by round-tripping the language SDKs under test.

## Regenerate

```bash
python3 clients/fixtures/generate.py
```

Writes `bin/**`, `catalog.json`, `MANIFEST.sha256`, `clients/c/fixture_registry.h`, and `clients/c/fixture_expectations.h`.

## Run tests

From the repository root:

```bash
CC=gcc bash clients/c/test.sh   # C/C++ wire suites (ASan/UBSan + pattern var-init)
./clients/java/test.sh
dotnet run --project clients/csharp/Volts.Tests/Volts.Tests.csproj
```

The C wire harness is built from `clients/c/fixture_catalog_run.c` (wrapper) and `clients/c/fixture_catalog.c` (shared runner). Each suite prints `*_wire_fixture_tests_ok passed=<N>` on success (currently 52 cases after `generate.py`).