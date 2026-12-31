"""Summarize complete and incomplete paired runs without discarding slow or failed trials."""

import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
from statistics import median
import sys

import roadmap_bench as bench


def load(path):
    return json.loads(path.read_text(encoding="utf8"))


def trial(directory, manifest, case, number, side):
    folder = directory / f"{case}-{number}-{side}"
    audit = {"round": number, "side": side}
    try:
        report = load(folder / "report.json")
        metrics = load(next(folder.glob("*.metrics.json")))
        run = report["cases"][0]
        raw = run["details"]
        if case != "replay":
            sample = raw["steps"][-1]
            audit.update(
                acked=sample["acked"],
                delivered=sample["observed"],
                achieved=sample["receiptAudit"],
                cpuPct=sample["cpu_pct"],
                rssMiB=sample["rss_mb"],
                p99Us=round(
                    1000
                    * max(sample[k]["p99_ms"] for k in ("latency", "worst_reader")),
                    2,
                )
                if sample["observed"]
                else None,
                p999Us=round(
                    1000
                    * max(sample[k]["p999_ms"] for k in ("latency", "worst_reader")),
                    2,
                )
                if sample["observed"]
                else None,
                drops=sample["drops"],
                gaps=sample["gaps"],
                duplicates=sample["duplicates"],
                unresolved=sample["unresolved"],
                errors=sample["errors"],
            )
        for file in [
            folder / "log",
            folder / "report.json",
            next(folder.glob("*.metrics.json")),
        ]:
            audit.setdefault("sha256", {})[file.name] = sha256(
                file.read_bytes()
            ).hexdigest()
        log = (folder / "log").read_text()
        if manifest["flags"].get("VOLTS_BENCH_BATCH_RX") == "1":
            bench.check_reader(case, log)
        bench.check_profile(case, manifest["flags"], log, report)
        audit.update(bench.score(case, report, metrics, manifest["seconds"]))
        if not run["passed"]:
            raise ValueError("underlying benchmark refused the run")
    except (
        AssertionError,
        StopIteration,
        ValueError,
        KeyError,
        IndexError,
        TypeError,
        ArithmeticError,
        OSError,
    ) as exc:
        audit["failure"] = str(exc) or type(exc).__name__
    return audit


def summarize(rows, case, requested):
    valid = []
    failures = []
    for number in range(1, requested + 1):
        pair = [r for r in rows if r["round"] == number]
        by_side = {r["side"]: r for r in pair}
        if (
            len(pair) != 2
            or set(by_side) != {"base", "candidate"}
            or any("failure" in r for r in pair)
        ):
            failures.append(f"round {number} lacks a valid pair")
            continue
        ref = by_side["base"]
        after = by_side["candidate"]
        if not after["next"]:
            failures.append(f"round {number} absolute gate")
        rate = after["value"] / ref["value"]
        tail = after.get("p99Us", 0) / ref["p99Us"] if ref.get("p99Us") else None
        if case.startswith("p"):
            rate = after["ingress"] / ref["ingress"]
        if rate < 0.95 or (tail is not None and tail > 1.05):
            failures.append(f"round {number} regression over five percent")
        valid.append([ref["value"], after["value"], rate, tail])
    if requested < 5:
        failures.append("need at least five rounds")
    summary = {"failures": failures, "validPairs": len(valid), "trials": rows}
    if valid:
        left, right, rates, tails = zip(*valid)
        summary.update(
            baseMedian=median(left),
            candidateMedian=median(right),
            minRatio=min(rates),
            maxRatio=max(rates),
            medianRatio=median(rates),
        )
        if median(rates) < 0.98:
            failures.append("throughput median below 98 percent")
        if tails[0] is not None:
            summary.update(medianP99Ratio=median(tails), worstP99Ratio=max(tails))
            if median(tails) > 1.05:
                failures.append("p99 median above 105 percent")
        if case == "r0":
            summary.update(
                candidateMinimum=min(right),
                candidateMaximum=max(right),
                stretchSuccess=sum(x >= 1_000_000 for x in right),
            )
    return summary


def report(directories):
    hashes = None
    cases = {}
    runs = []
    for directory in directories:
        meta = load(directory / "manifest.json")
        if hashes and hashes != meta["hashes"]:
            raise ValueError("cannot mix binary identities")
        hashes = meta["hashes"]
        runs.append(meta)
        trials = defaultdict(list)
        for number, case, side in meta["trials"]:
            trials[case].append(trial(directory, meta, case, number, side))
        for case, rows in trials.items():
            if case in cases:
                raise ValueError(f"repeated scenario {case}")
            cases[case] = summarize(rows, case, max(x["round"] for x in rows))
    missing = sorted(set(bench.DEFAULT_CASES + ("d1", "d10")) - cases.keys())
    flags = {json.dumps(item["flags"], sort_keys=True) for item in runs}
    check = [] if len(flags) == 1 else ["different runtime options"]
    if any(item["seconds"] < 30 for item in runs):
        check.append("screen duration below the 30-second reference")
    # This runner measures legacy sessions. The enabled-idle experiment
    # requires negotiated sessions and a separate, capability-aware client.
    if not any(m.get("idleSession") is True for m in runs):
        check.append("no separate enabled-idle comparison supplied")
    return {
        "modes": runs,
        "cases": cases,
        "missing": missing,
        "open": check,
        "screenPassed": not missing and all(not c["failures"] for c in cases.values()),
        "passed": not missing
        and not check
        and all(not c["failures"] for c in cases.values()),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folders", type=Path, nargs="+")
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    data = report(args.folders)
    args.out.parent.mkdir(exist_ok=True, parents=True)
    args.out.write_text(
        json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    for name, r in data["cases"].items():
        print(
            name,
            r["validPairs"],
            r.get("baseMedian"),
            r.get("candidateMedian"),
            r.get("medianRatio"),
            r.get("medianP99Ratio"),
            len(r["failures"]),
        )
    return 0 if data["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
