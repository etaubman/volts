"""P03-A02. An activated root must reject same-ID changes to wire semantics."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from native_recovery import (
    LAYOUT, MANIFEST, OPEN, ROOT, broker, check_first_image, frontier, json_snapshot,
    peer, publish, replay,
)

BIN = ROOT / "target/debug"
BROKER = Path(os.environ.get("VOLTS_BROKER_BIN", BIN / "volts-broker")).resolve()
COMPILER = Path(os.environ.get("VOLTS_LAYOUT_BIN", BIN / "volts-layout")).resolve()


def tree(root):
    # Detect writes, replacements and transient directory-entry changes.
    # A read alone can update atime, so it is deliberately excluded.
    result = {}
    for item in [root, *root.rglob("*")]:
        st = item.lstat()
        digest = hashlib.sha256(item.read_bytes()).hexdigest() if item.is_file() else None
        result[str(item.relative_to(root))] = (
            st.st_mode, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, digest)
    return result


def identity(layout):
    return (layout["topic"], layout["profileVersion"], layout["generation"],
            layout["schemaId"], layout["templateId"], layout["layoutVersion"],
            [(field["name"], field["id"]) for field in layout["fields"]])


def compile_report(*paths):
    return json.loads(subprocess.check_output([COMPILER, *paths], timeout=15))


def fingerprint(layout):
    # The checked-in fixture and changes below are already in canonical order.
    raw = json.dumps(layout, separators=(",", ":")).encode()
    return hashlib.sha256(b"volts-codec/v1\0" + raw).hexdigest()


def changes():
    # Each variant starts from the unchanged fixture. The four first
    # descriptors are individually valid, including their manifest hashes.
    manifest = MANIFEST.read_text()
    layout = json.loads(LAYOUT.read_text())
    layout["fields"][1]["scale"] = 5
    yield "scale", manifest.replace("scale: 4", "scale: 5"), layout, None

    layout = json.loads(LAYOUT.read_text())
    layout["fields"][0]["width"] += 1
    for field in layout["fields"][1:]:
        field["offset"] += 1
    layout["blockLength"] += 1
    yield "padding-width", manifest.replace("maxLength: 16", "maxLength: 17"), layout, None

    layout = json.loads(LAYOUT.read_text())
    codes = layout["fields"][4]["codes"]
    codes[0]["label"], codes[1]["label"] = codes[1]["label"], codes[0]["label"]
    yield "enum-code", manifest, layout, None

    layout = json.loads(LAYOUT.read_text())
    layout["fields"][3]["excludeSignedMin"] = True
    yield "null-convention", manifest, layout, None

    # This profile has exactly one pad byte convention. An operator cannot
    # silently select spaces or introduce an arbitrary null sentinel.
    for name, index, option, value in [
        ("space-padding", 0, "padding", "space"),
        ("explicit-null", 3, "nullValue", "-9223372036854775808"),
    ]:
        layout = json.loads(LAYOUT.read_text())
        layout["fields"][index][option] = value
        yield name, manifest, layout, f"unknown field `{option}`"


class RestartIdentity(unittest.TestCase):
    def test_restart_rejects_changed_meaning_at_fixed_ids(self):
        original = json.loads(LAYOUT.read_text())
        active = fingerprint(original)
        self.assertEqual(active, compile_report(MANIFEST, LAYOUT)["fingerprint"])
        self.assertEqual(MANIFEST.read_text().count("scale: 4"), 1)
        self.assertEqual(MANIFEST.read_text().count("maxLength: 16"), 1)
        print(f"broker={hashlib.sha256(BROKER.read_bytes()).hexdigest()} "
              f"original={active} identity={identity(original)}", flush=True)
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            data = out / "journal"
            with (out / "observer.jsonl").open("x") as ledger:
                with broker(BROKER, out, "original", data, create=True,
                            checkpoint_every=1) as (url, child, _):
                    with peer(url, active) as writer:
                        publish(writer, 1, OPEN, ledger)
                        child.kill()
                self.assertEqual(frontier(data), (1, 1, 0))
                check_first_image(data, OPEN)
                before = tree(data)

                for name, text, changed, problem in changes():
                    with self.subTest(name=name):
                        manifest, layout = out / f"{name}.yaml", out / f"{name}.json"
                        manifest.write_text(text)
                        description = compile_report(manifest)
                        self.assertEqual(description["schemaId"], "trading.quote")
                        self.assertEqual(description["schemaVersion"], "1.0.0")
                        changed["manifestHash"] = description["schemaHash"]
                        self.assertEqual(identity(changed), identity(original))
                        layout.write_text(json.dumps(changed))
                        if problem is None:
                            revised = compile_report(manifest, layout)["fingerprint"]
                            self.assertEqual(revised, fingerprint(changed))
                            self.assertNotEqual(revised, active)
                            refusal = "native root: native catalog or reader floor mismatch"
                        else:
                            result = subprocess.run([COMPILER, manifest, layout], timeout=15,
                                                    capture_output=True, text=True)
                            self.assertNotEqual(result.returncode, 0)
                            self.assertIn(problem, result.stderr)
                            revised = "unsupported"
                            refusal = problem
                        for mode in ["writer", "reader"]:
                            with broker(BROKER, out, f"{name}-{mode}", data, manifest=manifest,
                                        layout=layout, read_only=mode == "reader", refusal=refusal):
                                pass
                            self.assertEqual(tree(data), before)
                        print(f"{name}: {revised}, writer and reader refused before listen, "
                              "root unchanged", flush=True)

                with broker(BROKER, out, "recovered", data) as (url, _, _):
                    replay(url, active, 0, 1, [(1, 2)])
                    json_snapshot(url, 1)
                    with peer(url, active) as writer:
                        publish(writer, 1, OPEN, ledger, duplicate=True)
                self.assertEqual(tree(data), before)
                print("original layout recovered exact bytes and DURABLE duplicate at 1", flush=True)


if __name__ == "__main__":
    unittest.main()
