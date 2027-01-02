"""The approved XML importer must reject unsupported content before emission."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "spec/sbe/v1"
AAPL = SPEC / "provisional"
COMPILER = os.environ.get("VOLTS_LAYOUT_BIN", "target/debug/volts-layout")


class ExternalLayout(unittest.TestCase):
    def test_shuffled_descriptor_and_locations_reproduce_the_same_outputs(self):
        original = (SPEC / "quote.yaml").read_text()
        header, rows = original.split("fields:\n", 1)
        shuffled = header + "fields:\n" + "\n".join(reversed(rows.splitlines())) + "\n"
        schema = json.loads((SPEC / "quote.layout.json").read_bytes())
        outputs = []
        with tempfile.TemporaryDirectory() as folder:
            for name, manifest in [("original", original), ("different-path", shuffled)]:
                work = Path(folder) / name
                work.mkdir()
                yaml, raw = work / "topic.yaml", work / "descriptor.json"
                yaml.write_text(manifest)
                if manifest == shuffled:
                    schema["fields"][4]["codes"].reverse()
                    schema["fields"].reverse()
                    schema = dict(reversed(list(schema.items())))
                raw.write_text(json.dumps(schema))
                results = [subprocess.check_output([COMPILER, yaml, raw, *args], cwd=ROOT)
                           for args in [[], ["xml"], ["proto"]]]
                self.assertNotIn(str(work).encode(), b"".join(results))
                self.assertEqual(results[1], (SPEC / "quote.xml").read_bytes())
                self.assertEqual(results[2], (SPEC / "quote.proto").read_bytes())
                outputs.append(results)
            self.assertEqual(outputs[0], outputs[1])
            price = next(field for field in schema["fields"] if field["name"] == "price")
            price["id"] = 1
            raw.write_text(json.dumps(schema))
            rejection = subprocess.run([COMPILER, yaml, raw], capture_output=True, text=True, cwd=ROOT)
            self.assertNotEqual(rejection.returncode, 0)
            self.assertFalse(rejection.stdout)
            self.assertIn("fields.price (id 1)", rejection.stderr)

    def setUp(self):
        self.source = (SPEC / "quote.xml").read_text()

    def check(self, source, success, *, aapl=False, binding=None, layout=None):
        manifest = (AAPL if aapl else SPEC) / "quote.yaml"
        expected = SPEC / ("aapl.layout.json" if aapl else "quote.layout.json")
        with tempfile.TemporaryDirectory() as folder:
            schema = Path(folder) / "external.xml"
            schema.write_text(source)
            mapping = expected
            if layout is not None:
                mapping = Path(folder) / "layout.json"
                mapping.write_text(layout)
            extra = []
            if binding is not None:
                policy = Path(folder) / "binding.json"
                policy.write_text(binding)
                extra = ["--binding", policy]
            result = subprocess.run(
                [sys.executable, "scripts/import-native-xml.py", manifest, mapping, schema,
                 "--compiler", COMPILER, *extra],
                cwd=ROOT, text=True, capture_output=True,
            )
        if success:
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), json.loads(expected.read_text()))
        else:
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")

    def test_compatible_external_layout(self):
        changed = self.source.replace('id="42" version="1"', 'version="1" id="42"')
        self.check(changed.replace("  ", " "), True)

    def test_aapl_named_types_need_reviewed_binding(self):
        source = (AAPL / "quote.xml").read_text()
        binding = (AAPL / "binding.json").read_text()
        self.check(source, False, aapl=True)
        self.check(source, True, aapl=True, binding=binding)
        self.check(source.replace("  ", " "), True, aapl=True, binding=binding)
        self.check(source, False, binding=binding)  # same name, different Quote schema
        self.check(self.source, False, aapl=True, binding=binding)

    def test_aapl_rejects_domain_and_bundle_drift(self):
        source = (AAPL / "quote.xml").read_text()
        binding = (AAPL / "binding.json").read_text()
        layout = (SPEC / "aapl.layout.json").read_text()
        for old, new in [('version="0"', 'version="1"'), ('length="8"', 'length="9"'),
                         ('type="PriceE6"', 'type="TimeNs"'), ('offset="16"', 'offset="8"'),
                         ('</types>', '<type name="X" primitiveType="int8"/></types>')]:
            self.check(source.replace(old, new), False, aapl=True, binding=binding)
        for old, new in [('"scale": 6', '"scale": 7'), ("excluding", "including"),
                         ("quote.xml", "../other.xml")]:
            self.check(source, False, aapl=True, binding=binding.replace(old, new))
        self.check(source, False, aapl=True, binding=binding, layout=layout.replace(
            '"excludeSignedMin":true', '"excludeSignedMin":false'))
        self.check(source, False, aapl=True, binding="x" * 65537)

    def test_unapproved_semantics(self):
        for original, replacement in [
            ("</types>", '<unknown/></types>'),
            ("</sbe:message>", '<group name="rows" id="10"/></sbe:message>'),
            ("</sbe:message>", '<data name="extra" id="6"/></sbe:message>'),
            ("Scale 4", "Scale 6"),
            ('name="price"', 'name="price" presence="optional"'),
            ('<types>', '<types><xi:include href="file:///forbidden" xmlns:xi="http://www.w3.org/2001/XInclude"/>'),
            ('<sbe:messageSchema', '<!DOCTYPE s SYSTEM "file:///forbidden"><sbe:messageSchema'),
        ]:
            with self.subTest(replacement=replacement):
                self.check(self.source.replace(original, replacement), False)


if __name__ == "__main__":
    unittest.main()
