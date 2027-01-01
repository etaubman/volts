#!/usr/bin/env python3
"""P14-A03. Isolate matched broker stage tracing in paired, low-rate live trials."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

from native_bench import ROOT, SPEC, distribution, run, summarize, write_json

STAGES = ("publisher_ingress", "commit_lane_queue_wait", "topic_lock_acquisition",
          "wal_append_sync", "fan_out_enqueue", "session_ws_flush")
HISTOGRAM = ("p50_ns", "p99_ns", "p999_ns", "p9999_ns", "max_ns")
ERRORS = (OSError, RuntimeError, ValueError, TypeError, IndexError, KeyError,
          ZeroDivisionError, subprocess.SubprocessError)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def schedule(rows, rate, readers, every):
    require(all(type(v) is int for v in (rows, rate, readers, every))
            and 1 <= every <= rows and 1 <= readers <= 64
            and readers * rows <= 1_000_000 and 1 <= rate <= 1_000_000, "invalid trial dimensions")
    # The client's optional observer remains off in every arm.
    return [dict(codec=codec, phase=phase, rows=rows, rate=rate, readers=readers, floor="APPLIED",
                 replay=False, sampleEvery=0, brokerSampleEvery=interval)
            for codec in ("sbe", "protobuf")
            for phase, interval in (("baseline", 0), ("sampled", every), ("confirmation", 0))]


def check_trace(trace, rows, interval):
    count = (rows + interval - 1) // interval if interval else 0
    require(trace["tracesCompleted"] == count, "wrong completed trace count")
    require(trace["offsetBindCollisions"] == trace["droppedUnmatched"] == 0, "lost stage association")
    require(trace["unmatchedFlushes"] == 0, "unexpected unmatched flushes")
    stages = trace["perStage"]
    require(sorted(item["stage"] for item in stages) == sorted(STAGES), "missing or duplicate stage")
    maxima = {}
    for item in stages:
        h = item["latency"]
        require(h["samples"] == count, "wrong stage sample count")
        ns = [h[key] for key in HISTOGRAM]
        require(all(type(t) is int and t >= 0 for t in ns) and ns == sorted(ns)
                and (count or not any(ns)), "invalid stage histogram")
        maxima[item["stage"]] = ns[-1]
    require(trace["worstOutlierNs"] == max(maxima.values()) == maxima[trace["worstOutlierStage"]],
            "wrong worst stage")
    require(not count or trace["worstOutlierNs"] > 0, "empty sampled timing")
    return count


def analyze(folder, plan, fingerprint):
    recorded = json.loads((folder / "plan.json").read_text())
    require(recorded["brokerEnv"] == {"VOLTS_STAGE_TRACE_SAMPLE_EVERY": str(plan["brokerSampleEvery"])},
            "wrong broker instrumentation")
    client = recorded["client"]
    for flag, value in [("--codec", plan["codec"]), ("--rows", plan["rows"]), ("--rate", plan["rate"]),
                        ("--readers", plan["readers"]), ("--sample-every", 0)]:
        require(client.count(flag) == 1 and client[client.index(flag) + 1] == str(value),
                "wrong client option " + flag)
    require("--replay" not in client, "unexpected replay mode")
    result = summarize(folder, plan)
    if result["invalid"] and result["invalid"] != ["under-driven generator"]:
        return result
    counters = json.loads((folder / "counters.json").read_text())
    raw = json.loads((folder / "raw.json").read_text())
    before, after = counters["initial"], counters["final"]
    require(before["committedOffset"] == 0 and before["fingerprint"] == after["fingerprint"] == fingerprint,
            "wrong initial state or descriptor")
    require(before["generation"] == after["generation"] == 1 and before["codec"] == after["codec"] == "sbe",
            "unexpected canonical owner")
    require(raw["replayStartNs"] is None and not raw["samples"], "unexpected replay or client trace")
    require(raw["clientCpuNs"] > 0, "missing client CPU")
    cpu = counters["after"]["cpuNs"] - counters["before"]["cpuNs"]
    require(type(cpu) is int and cpu > 0, "missing process CPU")
    result["brokerCpuNs"] = cpu
    result["accepted"] = len(raw["receipts"])
    result["deliveries"] = sum(len(r["rows"]) for r in raw["readers"])
    pooled = [row["receiveNs"] - ack["dueNs"] for reader in raw["readers"]
              for row, ack in zip(reader["rows"], raw["receipts"], strict=True)]
    endpoints = result["distributions"]
    endpoints["pooled"] = distribution(pooled)
    result["worstReaderOrPooledP99Ns"] = max(v["p99Ns"] for k, v in endpoints.items() if k != "ack")
    check_trace(before["matchedStageTrace"], 0, 0)
    trace = after["matchedStageTrace"]
    result["traces"] = check_trace(trace, plan["rows"], plan["brokerSampleEvery"])
    result["unmatchedFlushes"] = trace["unmatchedFlushes"]
    result["stageMaxNs"] = {v["stage"]: v["latency"]["max_ns"] for v in trace["perStage"]}
    return result


def compare(trials):
    require(len(trials) == 6, "missing trial")
    groups = {}
    for codec, start in [("sbe", 0), ("protobuf", 3)]:
        group = trials[start:start + 3]
        invalid = [start + i for i, result in enumerate(group) if result["invalid"]]
        entry = {"invalidTrials": invalid, "withheld": bool(invalid)}
        if not invalid:
            for metric in ["brokerCpuNs", "clientCpuNs", "worstReaderOrPooledP99Ns"]:
                a, traced, b = [r[metric] for r in group]
                entry[metric] = dict(baseline=a, sampled=traced, confirmation=b,
                                     sampledMinusBaseline=traced - a, sampledMinusConfirmation=traced - b)
        groups[codec] = entry
    return groups


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def create(out, bins, dims):
    plans = schedule(**dims)
    files = [bins / "volts-broker", bins / "volts-layout", bins / "examples/native_bench",
             SPEC / "quote.yaml", SPEC / "quote.layout.json", Path(__file__),
             ROOT / "scripts/native_bench.py", ROOT / "Cargo.lock"]
    fingerprint = json.loads(subprocess.check_output([files[1], files[3], files[4]]))["fingerprint"]
    manifest = {"command": sys.argv, "dimensions": dims, "plan": plans, "fingerprint": fingerprint,
                "start": datetime.now(timezone.utc).isoformat(), "host": platform.uname()._asdict(),
                "sha256": {str(p): digest(p) for p in files}, "affinity": sorted(os.sched_getaffinity(0)),
                "git": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                "dirty": subprocess.check_output(["git", "status", "--short"], cwd=ROOT, text=True).splitlines(),
                "scope": "loopback diagnostic only, no capacity or release verdict"}
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "manifest.json", manifest)
    for index, plan in enumerate(plans):
        folder = out / f"{index:03}"
        try:
            require(all(digest(p) == manifest["sha256"][str(p)] for p in files[:5]), "artifact drift")
            run(folder, bins, plan)
            result = analyze(folder, plan, fingerprint)
        except ERRORS as error:
            folder.mkdir(exist_ok=True)
            result = {"invalid": [str(error)]}
        write_json(folder / "audit.json", result)
        print(index, plan["codec"], plan["phase"], result["invalid"] or "complete", flush=True)


def audit(out):
    manifest = json.loads((out / "manifest.json").read_text())
    plans = schedule(**manifest["dimensions"])
    require(plans == manifest["plan"], "trial order or dimensions changed")
    results = []
    for index, plan in enumerate(plans):
        folder = out / f"{index:03}"
        try:
            previous = json.loads((folder / "audit.json").read_text())
            result = analyze(folder, plan, manifest["fingerprint"])
            if previous != result:
                result["invalid"] = sorted(set(previous["invalid"] + result["invalid"] + ["audit mismatch"]))
        except ERRORS as error:
            result = {"invalid": [str(error)]}
        results.append(result)
    return {"trials": results, "comparisons": compare(results),
            "invalid": [i for i, r in enumerate(results) if r["invalid"]]}


def thresholds(report, out):
    columns = ["trial", "codec", "phase", "stream", *distribution([0]), "invalid"]
    writer = csv.DictWriter(out, fieldnames=columns)
    writer.writeheader()
    for i, result in enumerate(report["trials"]):
        for stream, values in result.get("distributions", {"missing": {}}).items():
            writer.writerow(dict(trial=i, codec=("sbe", "protobuf")[i // 3],
                                 phase=("baseline", "sampled", "confirmation")[i % 3],
                                 stream=stream, **values, invalid=" | ".join(result["invalid"])))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--binaries", type=Path, default=ROOT / "target/debug")
    cli.add_argument("--rows", type=int, default=6)
    cli.add_argument("--rate", type=int, default=1)
    cli.add_argument("--readers", type=int, default=2)
    cli.add_argument("--sample-every", type=int, default=2)
    cli.add_argument("--audit", action="store_true", help="derive results again from saved evidence")
    opt = cli.parse_args()
    if not opt.audit:
        create(opt.out, opt.binaries.resolve(), dict(rows=opt.rows, rate=opt.rate, readers=opt.readers,
                                                    every=opt.sample_every))
    result = audit(opt.out)
    if not opt.audit:
        write_json(opt.out / "summary.json", result)
        with (opt.out / "thresholds.csv").open("x", newline="") as out:
            thresholds(result, out)
    else:
        # The report and exported counts must still match the raw evidence.
        csv_buffer = io.StringIO(newline="")
        thresholds(result, csv_buffer)
        if (json.loads((opt.out / "summary.json").read_text()) != result or
                (opt.out / "thresholds.csv").read_bytes() != csv_buffer.getvalue().encode()):
            result["evidenceMismatch"] = True
    print(json.dumps(result, indent=2))
    return int(bool(result["invalid"]) or result.get("evidenceMismatch", False))


if __name__ == "__main__":
    sys.exit(main())
