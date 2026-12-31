"""Run generated bindings against a shared stream of valid and invalid wire records."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
ORDERS = ROOT / "examples/generated/orders"
CASES = json.loads((ORDERS / "fixtures.json").read_bytes())
LANGUAGES = "ts,python,rust,java,csharp,go,c,cpp"


def check_cli():
    binary = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug/volts"
    manifest = ROOT / "examples/manifests/orders.yaml"

    def run(*args, code=0):
        command = [binary, "schema", *args]
        result = subprocess.run(command, capture_output=True, timeout=15)
        assert result.returncode == code, (command, result.returncode, result.stderr)
        if result.stdout:
            return json.loads(result.stdout)

    original = run("validate", manifest)
    assert original["topic"] == CASES["topic"]
    assert original["schemaVersion"] == CASES["schemaVersion"]
    assert run("diff", manifest, manifest)["classification"] == "compatible"
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        changed = root / "next.json"
        doc = json.loads((ORDERS / "manifest.json").read_bytes())
        doc["fields"]["limitPrice"]["scale"] = 5
        doc["schemaVersion"] = "2.0.0"
        changed.write_text(json.dumps(doc), encoding="utf8")
        assert run("diff", manifest, changed, code=4)["classification"] == "breaking"
        record = root / "record.json"
        for group, code in (("valid", 0), ("invalid", 2)):
            for row in CASES[group]:
                record.write_text(json.dumps(row), encoding="utf8")
                run("validate", manifest, "--record", record, "--key", CASES["key"], code=code)
        output = root / "generated"
        generate = ["generate", manifest, "--lang", LANGUAGES, "--out", output]
        run(*generate, "--check", code=4)
        assert not output.exists()
        run(*generate)
        run(*generate, "--check")
        for path in output.iterdir():
            assert path.read_bytes() == (ORDERS / path.name).read_bytes(), path
        source = output / "topic.py"
        source.write_bytes(b"# local edits\n")
        run(*generate, "--check", code=4)
        run(*generate, code=2)
        assert source.read_bytes() == b"# local edits\n"
        run(*generate, "--force")
        run(*generate, "--check")
        run("generate", manifest, "--lang", "go", "--out", output / ".." / "escape", code=2)
        if os.name != "nt":
            source.unlink()
            source.symlink_to(record)
            before = record.read_bytes()
            run(*generate, "--force", code=2)
            assert record.read_bytes() == before
    print("CLI regeneration, migration and output protection passed")


def check_languages(out: Path, gson: Path):
    sys.path.insert(0, str(ORDERS))
    import topic
    assert topic.TOPIC == CASES["topic"] and topic.VERSION == CASES["schemaVersion"]
    vectors = CASES["valid"] + CASES["invalid"]
    expected = CASES["valid"] + [None] * len(CASES["invalid"])
    assert vectors[0]["leavesQty"] == "9007199254740993"
    assert vectors[0]["limitPrice"] == "12.340000"
    actual = []
    for row in vectors:
        try:
            decoded = topic.decode(row, CASES["key"])
        except ValueError:
            actual.append(None)
        else:
            actual.append(topic.encode(decoded))
    assert actual == expected, "Python"
    print(f"Python passed {len(actual)} vectors")

    stream = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in vectors)
    for name, command in {
        "TypeScript": ["node", out / "roundtrip.mjs"],
        "Go": [out / "RoundTrip"],
        "C": [out / "ctest"],
        "C++": [out / "cpptest"],
        "C#": ["dotnet", out / "RoundTrip.dll"],
        "Java": ["java", "-cp", os.pathsep.join([str(out), str(gson)]), "RoundTrip"],
    }.items():
        lines = subprocess.run(command, input=stream, encoding="utf8", stdout=subprocess.PIPE,
                               check=True, timeout=30).stdout.splitlines()
        assert len(lines) == len(expected), (name, len(lines))
        for index, (result, oracle) in enumerate(zip(lines, expected)):
            assert json.loads(result) == oracle, (name, index, vectors[index], result)
        print(f"{name} passed {len(lines)} vectors")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=ROOT / "target/dx-bindings")
    parser.add_argument("--gson", type=Path, default=ROOT / "target/java/gson-2.13.2.jar")
    options = parser.parse_args()
    check_cli()
    check_languages(options.out, options.gson)
