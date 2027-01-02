"""Q22-05 paired release screen. Keep all trials and withhold unequal comparisons."""
import argparse
import json
import math
from pathlib import Path
import platform
import subprocess
import sys

import dx_pair_report as audit
import roadmap_bench as bench

CASES = (*bench.DEFAULT_CASES, "d1", "d10")
ROUNDS = 5


def compare(case, rows):
    """Validate both halves of a pair before permitting any relative score."""
    for row in rows:
        if case == "r0":
            rate = row.get("value", row.get("unverifiedRate"))
            if rate is not None:
                row["deltaFromMillion"] = rate - 1_000_000
    for number in range(1, ROUNDS + 1):
        pair = [r for r in rows if r["round"] == number]
        if len(pair) != 2 or any("failure" in r for r in pair):
            continue
        # The replay scorer already requires five complete 5000-row ranges.
        if case != "replay" and any(pair[0][k] != pair[1][k] for k in ("acked", "delivered")):
            for row in pair:
                row["failure"] = "unequal work"
    return audit.summarize(rows, case, ROUNDS)


def analyze(folder, idle, hashes):
    manifest = audit.load(folder / "manifest.json")
    if manifest["hashes"] != hashes:
        raise ValueError("binary identity changed")
    if manifest.get("candidateFlags", {}) != ({"VOLTS_BENCH_IDLE_QUERY": "1"} if idle else {}):
        raise ValueError("unexpected idle configuration")
    report = {}
    for case in CASES:
        rows = []
        for number in range(1, ROUNDS + 1):
            for side in ("base", "candidate"):
                row = audit.trial(folder, manifest, case, number, side)
                if case == "r0" and "value" not in row:
                    # Keep a measured miss for diagnosis even if reconciliation
                    # failed. Never use a rejected sample to compute a ratio.
                    try:
                        path = folder / f"{case}-{number}-{side}" / "report.json"
                        steps = audit.load(path)["cases"][0]["details"]["steps"]
                        rate = steps[-1]["achievedIngressRate"]
                        if math.isfinite(rate):
                            row["unverifiedRate"] = rate
                    except (OSError, ValueError, KeyError, TypeError, IndexError):
                        pass
                if "failure" not in row:
                    log = (folder / f"{case}-{number}-{side}" / "log").read_text()
                    verified = log.splitlines().count("[Q22] idle session verified")
                    if verified != int(idle and side == "candidate"):
                        row["failure"] = "wrong idle session evidence"
                rows.append(row)
        report[case] = compare(case, rows)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("base", "candidate", "client", "out"):
        parser.add_argument("--" + key, type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir()
    driver = Path(__file__).with_name("roadmap_bench.py")
    base, candidate, client = map(bench.digest, (args.base, args.candidate, args.client))
    if base == candidate:
        parser.error("the candidate and reference must be distinct builds")
    result = dict(command=sys.argv, environment=platform.platform(), phases={})
    failed = False
    for mode in ("aa", "inactive", "idle"):
        folder = args.out / mode
        comparison = args.base if mode == "aa" else args.candidate
        cmd = [sys.executable, "-B", str(driver), "--base", str(args.base),
               "--candidate", str(comparison), "--client", str(args.client),
               "--out", str(folder), "--seconds", "30", "--rounds", str(ROUNDS),
               "--fixed-per-publisher", "7500000", "--cases", *CASES]
        if mode == "idle":
            cmd.append("--idle-query")
        phase = result["phases"][mode] = dict(command=cmd)
        with (args.out / f"{mode}.log").open("wb") as log:
            phase["exit"] = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
        try:
            hashes = dict(base=base, client=client, candidate=base if mode == "aa" else candidate)
            cases = phase["cases"] = analyze(folder, mode == "idle", hashes)
            for row in cases["r0"]["trials"]:
                print(mode, row["round"], row["side"], row.get("value", row.get("unverifiedRate", "unavailable")),
                      row.get("deltaFromMillion"), row.get("failure", ""))
            failed |= phase["exit"] != 0 or any(c["failures"] for c in cases.values())
        except (KeyError, OSError, ValueError, TypeError) as exc:
            phase["failure"] = str(exc)
            failed = True
        result["passed"] = not failed and mode == "idle"
        (args.out / "audit.json").write_text(json.dumps(result, indent=2))
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
