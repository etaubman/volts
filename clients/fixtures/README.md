# Client wire fixtures (P02)

Independent `flux.bin.v1` golden frames for C, C++, Java, and C# bindings. Bytes are produced only by `generate.py` from the wire layout in `spec/v1` / the 40-byte header definition—never by round-tripping the language SDKs under test.

## Regenerate

```bash
python3 clients/fixtures/generate.py
```

Writes `bin/**`, `catalog.json`, `MANIFEST.sha256`, and `clients/c/fixture_registry.h`.

## Run tests

From the repository root:

```bash
cc -std=c11 -Wall -Wextra -Werror clients/c/volts_wire.c clients/c/test_wire_fixtures.c -o /tmp/c-wire && /tmp/c-wire
./clients/c/test.sh          # includes C/C++ wire suites when volts-ffi is built
./clients/java/test.sh
./clients/csharp/test.sh
```

Each suite prints `*_wire_fixture_tests_ok passed=27` on success.