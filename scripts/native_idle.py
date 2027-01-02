#!/usr/bin/env python3
"""Run J2 on one frozen enabled broker with and without authenticated idle handles.

This is a complementary volatile experiment. Keep all invalid or missed trials.
Use the separate release packet to assess the entire qualification matrix.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys

from check_native_release import check_idle, count, read, require
from native_bench import ROOT, SPEC, write_json
from roadmap_bench import digest, scenario, score, steps

SUPPORTED = ("r0", "v1", "v10", "p1", "p10", "replay")
LIMITS = "Development evidence only. No release decision."


def schedule(cases, rounds, seed):
    require(len(set(cases)) == len(cases) and cases and set(cases) <= set(SUPPORTED), "invalid cases")
    count(rounds, 1)
    rng = random.Random(count(seed))
    for case in cases:
        first = rng.choice(["AB", "BA"])
        for index in range(rounds + 1):
            order = "AA" if index == 0 else (first if index % 2 else first[::-1])
            for side in order:
                yield {"case": case, "round": index, "side": side}


def command(folder, plan, run):
    case = run["case"]
    cmd = [plan["client"], "--broker", plan["broker"], "--memory-profile", "desktop-8g",
           "--data-root", str(folder / "data"), "--publishers", "4",
           "--publisher-window-paced", "16384", "--publisher-window-unthrottled", "2048",
           "--json", str(folder / "report.json"), "--scenarios", scenario(case)]
    if case == "replay":
        return cmd + ["--replay-messages", "50000"]
    return cmd + ["--modes", "volatile", "--subs", case[1:], "--steps", ",".join(map(str, steps(case))),
                  "--step-secs", str(plan["seconds"])]


def settings(folder, plan, run):
    n = plan["idle"] if run["side"] == "B" else 0
    return {"VOLTS_BENCH_J2": f"{plan['codec']}/{n}", "VOLTS_BENCH_METRICS_DIR": str(folder),
            "VOLTS_BENCH_CACHE_LAT": "1"}


def audit(out):
    plan = read(out / "plan.json")
    require(plan["codec"] in ("sbe", "protobuf") and count(plan["idle"], 1) <= 500, "bad idle plan")
    require(count(plan["seconds"], 1) and plan["cases"], "missing timed plan")
    require(all(len(plan["hashes"][k]) == 64 for k in ("client", "broker", "layout", "schema")), "missing hashes")
    rows = []
    for i, run in enumerate(schedule(plan["cases"], plan["rounds"], plan["seed"])):
        folder = out / f"{i:03d}"
        case = run["case"]
        row = dict(run, invalid=[])
        try:
            launch = read(folder / "launch.json")
            # Preserve absolute launch paths but allow auditing on a different machine.
            original = Path(plan["out"]) / folder.name
            require(launch["command"] == command(original, plan, run)
                    and launch["settings"] == settings(original, plan, run), "wrong launch")
            require(launch["before"] == launch["after"] == plan["hashes"], "input drift")
            require(digest(folder / "layout.json") == plan["hashes"]["layout"]
                    and digest(folder / "quote.yaml") == plan["hashes"]["schema"], "compiled fixture drift")
            metrics = read(folder / f"report.{scenario(case)}.metrics.json")
            n = plan["idle"] if run["side"] == "B" else 0
            check_idle(read(folder / "idle.json"), metrics, plan["codec"], n, plan["fingerprint"])
            row["idleBindings"] = n
            require(launch["exit"] == 0, f"driver exit {launch['exit']}")
            result = read(folder / "report.json")
            row.update(score(case, result, metrics, plan["seconds"]))
        except (OSError, ValueError, ArithmeticError, IndexError, KeyError, TypeError, AttributeError) as exc:
            row["invalid"].append(str(exc))
        rows.append(row)
    return {"scope": LIMITS, "trials": rows, "valid": all(not row["invalid"] for row in rows),
            "allNext": all(row.get("next") is True for row in rows)}


def run(out, args):
    bins = args.bin_dir.resolve()
    files = {"client": bins / "volts_stress_bench", "broker": bins / "volts-broker",
             "layout": SPEC / "quote.layout.json", "schema": SPEC / "quote.yaml"}

    def hashes():
        return {key: digest(file) for key, file in files.items()}

    trials = list(schedule(args.cases, args.rounds, args.seed))
    descriptor = json.loads(subprocess.check_output([bins / "volts-layout", files["schema"], files["layout"]]))
    out.mkdir(parents=True, exist_ok=False)
    plan = dict(client=str(files["client"]), broker=str(files["broker"]), out=str(out), hashes=hashes(),
                fingerprint=descriptor["fingerprint"], cases=args.cases, rounds=args.rounds, seconds=args.seconds,
                idle=args.idle, seed=args.seed, codec=args.codec, system=platform.platform(),
                revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                modified=bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT)))
    write_json(out / "plan.json", plan)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("VOLTS_", "TOKIO_", "BROKER_CPUS", "PUBLISHER_CPUS", "RUST_LOG"))}
    for i, trial in enumerate(trials):
        folder = out / f"{i:03d}"
        folder.mkdir()
        launch = dict(command=command(folder, plan, trial), settings=settings(folder, plan, trial), before=hashes())
        write_json(folder / "launch.json", launch)
        require(launch["before"] == plan["hashes"], "inputs changed before launch")
        with (folder / "log").open("wb") as log:
            proc = subprocess.run(launch["command"], stdout=log, stderr=subprocess.STDOUT, cwd=ROOT,
                                  env={**env, **launch["settings"]})
        launch.update(exit=proc.returncode, after=hashes())
        write_json(folder / "launch.json", launch)
        print(i, trial, "driver exit", proc.returncode, flush=True)
    write_json(out / "summary.json", audit(out))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    cli.add_argument("--cases", choices=SUPPORTED, nargs="+", default=["r0"])
    cli.add_argument("--codec", choices=["sbe", "protobuf"], default="sbe")
    cli.add_argument("--rounds", type=int, default=5)
    cli.add_argument("--seed", type=int, default=42)
    cli.add_argument("--seconds", type=int, default=30)
    cli.add_argument("--idle", type=int, default=10)
    cli.add_argument("--audit", action="store_true")
    args = cli.parse_args()
    if not 1 <= args.idle <= 500 or min(args.rounds, args.seconds) < 1 or args.seed < 0:
        cli.error("require 1–500 idle peers, positive rounds and seconds, and a nonnegative seed")
    out = args.out.resolve()
    if not args.audit:
        run(out, args)
    summary = audit(out)
    require(summary == read(out / "summary.json"), "saved result differs from raw evidence")
    print(json.dumps(summary, indent=2))
    # A short functional run can verify negotiation and ledger checks only.
    return int(not summary["valid"])


if __name__ == "__main__":
    sys.exit(main())
