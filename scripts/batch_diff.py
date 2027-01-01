#!/usr/bin/env python3
"""Cross-client view-batch reducer differential (seeded generator from Q05)."""

from __future__ import annotations

import argparse
import collections
import copy
import itertools
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import desk_p10_view_batch as py

ROOT = Path(__file__).resolve().parents[1]


def snap(outcome: str, rows: list, cp: str) -> list:
    return [outcome, cp, rows]


def generate_cases(base: dict, template: dict) -> list[dict]:
    cases: list[dict] = []
    initial = [dict(x, rank=i) for i, x in enumerate(base["rows"])]

    def add(kind: str, frames: list, expected: list) -> None:
        cases.append(
            dict(
                id=f"{kind}-{len(cases):04d}",
                kind=kind,
                frames=frames,
                expected=expected,
            )
        )

    def make(parts: int, i: int) -> dict:
        return dict(template, parts=parts, part=i, dseq=str(9 + i), removes=[], moves=[], upserts=[])

    bad = [snap("invalidate", initial, "100")]

    for width in (1, 2, 3):
        for end in itertools.permutations("ABCD", width):
            ops: list = []
            final: list = []
            for old in "AB":
                if old not in end:
                    ops.append(("removes", dict(key=old, reason="WINDOW_EXIT", version="103")))
            for i, key in enumerate(end):
                if key in "AB":
                    prev = initial["AB".index(key)]
                    final.append(dict(prev, rank=i))
                    if i != prev["rank"]:
                        ops.append(("moves", [key, i]))
                else:
                    row = dict(
                        key=key,
                        version=str(101 + "CD".index(key)),
                        rank=i,
                        data={"symbol": key, "bid": "102.00"},
                    )
                    ops.append(("upserts", row))
                    final.append(row)
            for n in range(1, len(ops) + 1):
                for assignment in itertools.product(range(n), repeat=len(ops)):
                    if len(set(assignment)) != n:
                        continue
                    frames = [dict(make(n, i), count=width) for i in range(n)]
                    for (field, change), i in zip(ops, assignment):
                        frames[i][field].append(change)
                    add(
                        f"valid{n}",
                        frames,
                        [snap("staged", initial, "100")] * (n - 1) + [snap("commit", final, "103")],
                    )

    for key, val in [
        ("group", "99"),
        ("group", "009"),
        ("group", "0"),
        ("part", False),
        ("parts", True),
        ("part", 1),
        ("parts", 17),
        ("dseq", "10"),
        ("dseq", "09"),
        ("baseOffset", "99"),
        ("epoch", 4),
        ("toRevision", 5),
        ("count", 1),
        ("queryRevision", 5),
    ]:
        add(f"bad_{key}", [dict(template, **{key: val})], bad)

    for section, key, val in [
        ("upserts", "rank", True),
        ("upserts", "version", "104"),
        ("upserts", "key", ""),
        ("removes", "reason", "UNKNOWN"),
    ]:
        frame = copy.deepcopy(template)
        frame[section][0][key] = val
        add(f"bad_{section}_{key}", [frame], bad)

    frame = copy.deepcopy(template)
    frame["moves"][0][1] = False
    add("bad_move_rank", [frame], bad)
    return cases


def load_inputs() -> tuple[dict, list[dict]]:
    fixtures = py.load_fixtures()
    base = fixtures["base"]
    template = next(x for x in fixtures["cases"] if x["id"] == "valid-single")["frames"][0]
    return base, generate_cases(base, template)


def filter_cases(cases: list[dict], mode: str) -> list[dict]:
    if mode == "full":
        return cases
    if mode == "quick":
        return [c for c in cases if c["kind"] == "valid1" or c["kind"].startswith("bad_")]
    raise ValueError(mode)


def run_typescript(base: dict, cases: list[dict]) -> list:
    js = """
import {ViewBatchReducer} from './clients/typescript/src/view_batch.ts';
const data=JSON.parse(await import('node:fs').then(m=>m.readFileSync(0,'utf8')));
const res=data.cases.map(c=>{
  const r=new ViewBatchReducer(data.base,true);
  return c.frames.map(f=>[r.apply(f),r.checkpoint,structuredClone(r.rows)])
});
console.log(JSON.stringify(res))
"""
    proc = subprocess.run(
        ["node", "--experimental-transform-types", "--input-type=module", "-e", js],
        input=json.dumps(dict(base=base, cases=cases)),
        text=True,
        capture_output=True,
        cwd=ROOT,
    )
    if proc.returncode:
        raise RuntimeError(proc.stderr or proc.stdout)
    return json.loads(proc.stdout)


def replay_python(base: dict, frames: list) -> list:
    reducer = py.ViewBatchReducer(base, True)
    out = []
    for frame in frames:
        outcome = reducer.apply(frame)
        out.append([outcome, reducer.checkpoint, copy.deepcopy(reducer.rows)])
        if outcome == "invalidate":
            break
    return out


def eq(a, b) -> bool:
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def run_parity(mode: str = "full") -> dict:
    base, all_cases = load_inputs()
    cases = filter_cases(all_cases, mode)
    for case in cases:
        case["python"] = replay_python(base, case["frames"])
    ts_results = run_typescript(base, cases)
    stats: collections.defaultdict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    failures = []
    disagreements = 0
    for case, ts in zip(cases, ts_results, strict=True):
        case["typescript"] = ts
        row = stats[case["kind"]]
        row["cases"] += 1
        for key in ("typescript", "python"):
            row[f"{key}Wrong"] += int(not eq(case[key], case["expected"]))
        if not eq(ts, case["python"]):
            disagreements += 1
            row["disagree"] += 1
        if any(not eq(case[k], case["expected"]) for k in ("typescript", "python")):
            failures.append(case["id"])
    return dict(
        mode=mode,
        total=len(cases),
        failed=len(failures),
        disagreements=disagreements,
        summary={k: dict(v) for k, v in stats.items()},
        failureIds=failures,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("quick", "full"),
        default="full",
        help="quick=valid1+bad cases; full=seeded 1,010-case differential",
    )
    args = parser.parse_args()
    report = run_parity(args.mode)
    print(json.dumps(report, indent=2, sort_keys=True))
    return int(bool(report["failed"] or report["disagreements"]))


if __name__ == "__main__":
    raise SystemExit(main())