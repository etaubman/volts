#!/usr/bin/env python3
"""Import a fixed SBE XML document against an operator-approved mapping.

Only the normalized, independently compiled descriptor is written to stdout.
No XML, entity resolver, or code generator enters the broker runtime.
"""
import argparse
import hashlib
import json
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


def bounded(path):
    with path.open("rb") as source:
        raw = source.read(65537)
    if len(raw) > 65536:
        raise ValueError(f"{path.name} exceeds 64 KiB")
    return raw


def pinned(path, sha):
    raw = bounded(path)
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError(f"unapproved AAPL input: {path.name}")
    return raw


def structure(xml):
    text = xml.decode("utf-8")
    if text.startswith("<?xml "):
        declaration, end, text = text.partition("?>")
        if not end or declaration not in (
            '<?xml version="1.0" encoding="UTF-8"',
            '<?xml version="1.0"',
        ):
            raise ValueError("expected an optional UTF-8 XML declaration")
    if any(token in text for token in ("<!", "<?", "&", "\0")):
        raise ValueError("declarations, entities and processing instructions forbidden")
    root = ET.fromstring(text)
    # Comparing preorder plus arity enforces all fields and nesting without
    # recursive descent on an input-controlled tree. Attribute order and
    # indentation are irrelevant. Unknown tags/attributes fail closed.
    return [
        (node.tag, node.attrib, len(node), (node.text or "").strip(), (node.tail or "").strip())
        for node in root.iter()
    ]


def aapl_fields(raw, binding):
    # The external aliases do not specify price scale or the narrower time
    # domain. Support precisely the reviewed P04 binding, without following
    # any paths from it. Compare every XML element before resolving aliases.
    reference = Path(__file__).resolve().parents[1] / "spec/sbe/v1/provisional/quote.xml"
    expected = pinned(reference, "7b0ad1ee38ed0072f7bdd732894074e218e832938749492eaf14eae18fefb110")
    if structure(raw) != structure(expected):
        raise ValueError("XML does not match the approved AAPL schema")
    mapping = json.loads(pinned(binding, "191e76277f34efcc3f201a1de4676c15044669229bc003dc3a39fc53f8d343fb"))
    types, message = ET.fromstring(raw.decode("utf-8"))
    aliases = {t.attrib["name"]: t.attrib for t in types.findall("type")}
    fields = []
    for node, policy in zip(message, mapping["fields"], strict=True):
        attrs = node.attrib
        primitive = aliases[attrs["type"]]
        width = int(primitive["length"]) if primitive["primitiveType"] == "char" else 8
        field = {"name": attrs["name"], "id": int(attrs["id"]), "offset": int(attrs["offset"]), "width": width}
        if any(policy[k] != v for k, v in field.items()):
            raise ValueError("XML and AAPL field mapping disagree")
        if attrs["type"] == "PriceE6":
            field["scale"] = policy["scale"]
        if attrs["type"] == "TimeNs":
            field["excludeSignedMin"] = policy["domain"] == "signed i64 excluding -9223372036854775808"
        fields.append(field)
    return fields


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest")
    parser.add_argument("layout")
    parser.add_argument("xml", type=Path)
    parser.add_argument("--binding", type=Path, help="reviewed AAPL binding.json from the P04 fixture")
    parser.add_argument("--compiler", default="target/debug/volts-layout")
    args = parser.parse_args()
    raw = bounded(args.xml)
    compiler = [args.compiler, args.manifest, args.layout]
    if args.binding:
        fields = aapl_fields(raw, args.binding)
        result = json.loads(subprocess.check_output(compiler))
        if (result["fingerprint"] != "579df44b12282fb214a034fa389bc3ec1ada01345bd66a0527a666a0b983d03f"
                or result["descriptor"]["fields"] != fields):
            raise ValueError("manifest or layout differs from the approved AAPL binding")
    else:
        expected = subprocess.check_output([*compiler, "xml"])
        if structure(raw) != structure(expected):
            raise ValueError("XML is not the approved fixed layout")
        result = json.loads(subprocess.check_output(compiler))
    print(json.dumps(result["descriptor"], indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, ET.ParseError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
