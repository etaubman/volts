"""Check catalog and case coverage, leaving the result of each test to its native runner."""
from collections import Counter
from pathlib import Path
import json
import re
import sys

ROOT=Path(__file__).resolve().parents[1]


def load(file):
    return json.loads((ROOT / file).read_text(encoding="utf-8"))


def check():
    cases=load("fixtures/dx/scenarios.json")["cases"]
    ids=[r["id"] for r in cases]
    if len(ids) != len(set(ids)) or len(ids)!=112:
        raise ValueError("Expected 112 unique kit cases")
    source=(ROOT/"docs/dx-acceptance.md").read_text(encoding="utf-8")
    rows=re.findall(r"^\| ([A-Z0-9]+-\d+) \| \[([x ])\] \| (.*?) \| (.*?) \|$",source,re.M)
    if Counter(r[0] for r in rows)!=Counter(ids):
        raise ValueError("A case is missing or appears twice in the acceptance table")
    for case,mark,expected,proof in rows:
        if not expected.strip():
            raise ValueError(f"Missing criterion for {case}")
        if mark=="x" and "](../" not in proof:
            raise ValueError(f"Missing evidence for {case}")
        for target in re.findall(r"\]\(([^)]+)\)",proof):
            path=(ROOT/"docs"/target.partition("#")[0]).resolve()
            if not path.is_relative_to(ROOT) or not path.is_file():
                raise ValueError(f"Bad test link for {case}: {target}")
    passed=sum(r[1]=="x" for r in rows)
    progress=(ROOT/"docs/dx-progress.md").read_text(encoding="utf-8")
    packages=re.findall(r"^\| ([A-Z][0-9]{2,3}) \| \[[x ]\]",progress,re.M)
    if len(packages)!=32 or set(packages)!={r["workPackage"] for r in cases}:
        raise ValueError("Work package checklist does not match the acceptance catalog")
    for body in [source,progress]:
        if f"{passed} of {len(cases)}" not in body:
            raise ValueError("Stale acceptance summary")
    caps=load("spec/dx/capabilities.json")["capabilities"]
    operations=[op for definition in caps.values() for op in definition["requests"]]
    catalog=load("spec/dx/extension.schema.json")
    examples=load("fixtures/dx/wire-schema-vectors.json")
    entries=[ref["$ref"].split("/")[-1] for ref in catalog["oneOf"]]
    if Counter(entries)!=Counter(operations) or Counter(x["op"] for x in examples["valid"])!=Counter(entries):
        raise ValueError("Capability, schema and valid operation names differ")
    print(f"{len(packages)} packages, {len(rows)} cases, {passed} with evidence and {len(entries)} catalog operations")
    if "--validate-schema" in sys.argv:
        from jsonschema import Draft202012Validator
        Draft202012Validator.check_schema(catalog)
        validator=Draft202012Validator(catalog)
        for point in examples["valid"]:
            validator.validate(point)
        for point in examples["invalid"]:
            if validator.is_valid(point):
                raise ValueError(f"Accepted invalid {point['op']}")
        print(f"Schema checked {len(examples['valid'])} positive and {len(examples['invalid'])} negative frames")
    if "--require-complete" in sys.argv and passed!=len(rows):
        raise SystemExit("Open acceptance cases remain")

if __name__=="__main__":
    check()
