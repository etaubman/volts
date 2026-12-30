"""Audit fixed-rate fan-out measurements from roadmap_bench.py or a single-broker run.

Compare the same set of subscribers in every round. A significant fixed cost
can make even a straight line look good in ratio tests. Always report marginal
costs too. These are empirical measurements over a finite range.
"""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import statistics

import roadmap_bench as bench


CORE = (1, 2, 4, 5, 8, 10)


def summarize(points, readers=CORE):
    """points maps reader count to the ordered trial scores for that count."""
    bench.require(set(readers) <= points.keys(), "missing reader count")
    rounds = len(points[1])
    bench.require(rounds > 0 and all(len(points[n]) == rounds for n in readers),
                  "incomplete comparison")
    for n in readers:
        for r in points[n]:
            bench.require("error" not in r and math.isfinite(r["value"]) and r["value"] > 0,
                          f"invalid trial at {n} readers")
    med = {n: statistics.median(x["value"] for x in points[n]) for n in readers}
    x = [math.log(n) for n in readers]
    y = [math.log(med[n]) for n in readers]
    slope = statistics.linear_regression(x, y).slope
    pairs = [(n, 2*n) for n in readers if 2*n in readers]
    growth = {f"{n}->{m}": med[m] / med[n] for n, m in pairs}
    # Test each round too. A ratio of medians alone can hide an unstable run.
    worst = {f"{n}->{m}": max(b["value"] / a["value"] for a, b in
                              zip(points[n], points[m], strict=True)) for n, m in pairs}
    below_double = all(v < 2 for v in growth.values())
    cap = all(r["next"] for n in readers for r in points[n])
    anchor = all(r["stretch"] for r in points[1])
    costs = [(med[5]-med[1])/4, (med[10]-med[5])/5]
    return {
        "rounds": rounds,
        "medianUs": med,
        "doublingRatios": growth,
        "worstRoundRatios": worst,
        "tenVsOne": med[10]/med[1],
        "logLogSlope": slope,
        "addedUsPerSubscriber": {"1->5": costs[0], "5->10": costs[1]},
        "decliningMarginalCost": costs[1] < costs[0],
        "medianGrowthBelowProportional": below_double and slope < 1,
        "everyRoundBelowDouble": all(v < 2 for v in worst.values()),
        "everyTrialWithin400us": cap,
        "everySingleReaderWithin150us": anchor,
        "everyTenReaderWithin150us": all(r["stretch"] for r in points[10]),
    }


def read(path):
    return json.loads(path.read_bytes())


def audit(folder, side="candidate"):
    """Recompute scores from raw counts and reject missing or mixed profiles."""
    manifest = read(folder / "manifest.json")
    seconds = manifest["seconds"]
    rows = [json.loads(line) for line in (folder / "results.jsonl").read_text().splitlines()]
    paired = "flags" in manifest
    points = defaultdict(list)
    common = None
    for index, (trial, row) in enumerate(zip(manifest["trials"], rows, strict=True)):
        if paired:
            number, name, which = trial
            bench.require((number, name, which) == (row["round"], row["name"], row["side"]),
                          "changed trial order")
            if which != side or not name.startswith("p"):
                continue
            label = f"{name}-{number}-{which}"
            flags = manifest["flags"]
        else:
            name, flags = trial
            label = f"{name}-{index}"
            bench.require(row["label"] == label and row["flags"] == flags, "changed trial")
        bench.require(name.startswith("p") and name in bench.TARGETS, "expected a paced case")
        n = int(name[1:])
        if paired:
            bench.require(number == len(points[n])+1, "missing or repeated round")
        common = flags if common is None else common
        bench.require(flags == common, "mixed execution profiles")
        root = folder / label
        command = read(root / "command.json")
        cmd = command["cmd"] if isinstance(command, dict) else command
        for option, expected in [("--subs", str(n)), ("--scenarios", bench.scenario(name)),
                                 ("--publishers", "4"), ("--steps", "10000,200000"),
                                 ("--modes", "volatile"), ("--step-secs", str(seconds)),
                                 ("--memory-profile", "desktop-8g"),
                                 ("--publisher-window-paced", "16384"), ("--label", label)]:
            bench.require(cmd.count(option) == 1 and cmd[cmd.index(option)+1] == expected,
                          f"wrong {option} for {label}")
        if "error" in row:
            points[n].append({"error": row["error"]})
            continue
        data = read(root / "report.json")
        snap = read(root / f"report.{bench.scenario(name)}.metrics.json")
        log = (root / "log").read_text(encoding="utf8")
        if flags.get("VOLTS_BENCH_BATCH_RX") == "1":
            bench.check_reader(name, log)
        bench.check_profile(name, flags, log, data)
        result = bench.score(name, data, snap, seconds)
        bench.require(all(row[k] == v for k, v in result.items()), "score mismatch")
        step = data["cases"][0]["details"]["steps"][-1]
        bench.require(step["latency"]["n"] == n*step["acked"] and
                      step["worst_reader"]["n"] == step["acked"], "histogram coverage")
        result.update(p999Us=step["max_reader_p999_ms"]*1000,
                      over400=step["worstReaderOver400us"], over150=step["worstReaderOver150us"],
                      samples=step["validSamples"], cpuPct=step["cpu_pct"])
        points[n].append(result)
    return dict(points)


def analyze(points, seconds):
    summary = summarize(points)
    summary["eligibleForReview"] = (
        seconds >= 30 and summary["rounds"] >= 3
        and summary["medianGrowthBelowProportional"]
        and summary["decliningMarginalCost"]
        and summary["everyRoundBelowDouble"]
        and summary["everyTrialWithin400us"]
        and summary["everySingleReaderWithin150us"]
    )
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--side", choices=("base", "candidate"), default="candidate")
    args = parser.parse_args()
    measured = audit(args.folder, args.side)
    print(json.dumps({"trials": measured}, indent=2))
    summary = analyze(measured, read(args.folder / "manifest.json")["seconds"])
    print(json.dumps(summary, indent=2))
    raise SystemExit(0 if summary["eligibleForReview"] else 1)
