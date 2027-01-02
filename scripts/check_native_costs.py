#!/usr/bin/env python3
"""Check the fixed-quote CPU budget without certifying a host or release."""
import argparse
import csv
import json
import sys
from pathlib import Path


def check_costs(rows, *, million=False):
    validations = 1_000_000 if million else 100_000
    arms = {}
    issues = []
    for row in rows:
        arms.setdefault(row["phase"], []).append(row)
    rounds = []
    for codec in ("Sbe", "Protobuf"):
        for index, pair in enumerate(("AA", "AB", "BA", "AB", "BA", "AB")):
            name = f"validate-{codec}-{index}-{pair}"
            group = arms.get(name, [])
            expected = ["json" if arm == "A" else codec for arm in pair]
            if [r["arm"] for r in group] != expected:
                issues.append(f"{name}: missing, unexpected or reordered arms")
                continue
            cpu = [int(r["thread_cpu_ns"] or 0) for r in group]
            if min(cpu) <= 0 or any(int(r["operations"]) != validations for r in group):
                issues.append(f"{name}: incomplete CPU or denominator")
                continue
            if pair == "AA":
                rounds.append({"phase": name, "aaDifferencePct": 100 * (cpu[1] / cpu[0] - 1)})
                continue
            control = cpu[pair.index("A")]
            candidate = cpu[pair.index("B")]
            allocation = int(group[pair.index("B")]["allocations"])
            meets = candidate * 100 <= control * 85
            rounds.append({"phase": name, "cpuReductionPct": 100 * (1 - candidate / control),
                           "atLeast15Pct": meets, "candidateAllocations": allocation})
            if not meets:
                issues.append(f"{name}: below CPU target")
            if allocation:
                issues.append(f"{name}: native validation allocated")
        reads = [r for r in arms.get("bound-read", []) if r["arm"] == codec]
        if len(reads) != 1 or int(reads[0]["operations"]) != 1000000 or int(reads[0]["allocations"]):
            issues.append(f"{codec}: missing or allocating bound reads")
    return {"scope": "isolated validation only", "rounds": rounds, "issues": issues}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("costs", type=Path)
    parser.add_argument("--million", action="store_true", help="require 1,000,000 validations per arm")
    args = parser.parse_args()
    with args.costs.open(newline="") as source:
        result = check_costs(csv.DictReader(source), million=args.million)
    print(json.dumps(result, indent=2))
    sys.exit(int(bool(result["issues"])))
