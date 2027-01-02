"""Run paired Linux loopback screens with a single frozen, receipt-auditing client.

Use a new directory per invocation. A failed trial is preserved and fails its
pair. Cases j1/j10 require journaled receipts. The additional d1/d10 cases
require negotiated DURABLE replies and a final synced watermark. They measure
local disk durability, not power loss, replica failover or quorum commit.
No pair can compensate for missing deliveries or an exceeded tail budget.
This runner checks numeric targets. It does not certify releases.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys

# Ingress writes per second, except for p1/p10 (microseconds) and replay (rows/s).
TARGETS = {
    "r0": (750_000, 1_000_000),
    "v1": (400_000, 600_000),
    "j1": (300_000, 500_000),
    "v10": (250_000, None),
    "j10": (225_000, None),
    "p1": (400, 150),
    "p10": (400, 150),
    "replay": (2_500_000, 5_000_000),
}


DEFAULT_CASES = tuple(TARGETS)
# Supplemental strict runs are explicit and cannot replace a journaled row.
TARGETS.update(d1=TARGETS["j1"], d10=TARGETS["j10"])
# Supplemental latency points use the same exact-count checks. They do
# not add roadmap rows or change the default release workload.
SCALING_READERS = (1, 2, 4, 5, 8, 10, 16, 20, 32)
TARGETS.update({f"p{n}": TARGETS["p1"] for n in SCALING_READERS})


def strict_case(name):
    return name in ("d1", "d10")


def case_flags(name):
    return {"VOLTS_BENCH_STRICT": "1"} if strict_case(name) else {}


def require(ok, description):
    if not ok:
        raise ValueError(description)


def zero(obj, fields):
    for key in fields.split():
        require(obj[key] == 0, f"{key} = {obj[key]}")


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def scenario(name):
    if name == "replay":
        return "bookmark.replay.memory"
    return f"ramp.{'durable' if name.startswith(('j', 'd')) else 'volatile'}.{name[1:]}sub"


def steps(name):
    if name == "r0":
        return [0]
    return [10_000, 200_000 if name.startswith("p") else 0]


def replay_rates(rows):
    require(len(rows) == 5, "missing replay")
    for r in rows:
        zero(r, "corrupted duplicates gaps out_of_order postEndFrames")
        require(r["error"] is None and r["first_offset"] == 45_001
                and r["last_offset"] == 50_000, "invalid replay range")
        require(r["expected"] == r["preEndFrames"] == r["frames"] == 5000,
                "incomplete replay")
        require(0 < r["replay_end_ms"] <= r["validated_ms"] <= r["ms"]
                and math.isfinite(r["ms"]), "replay timing")
    return {key: 25_000_000 / sum(r[field] for r in rows)
            for key, field in [("value", "replay_end_ms"), ("validated", "validated_ms")]}


def check_step(s, readers, journaled, offered, seconds, *, strict=False):
    require(s["offered_rate"] == offered, "wrong step")
    n = s["acked"]
    require(n > 0 and n == s["intended"] == s["submitted"] == s["published"],
            "publisher count")
    require(s["validSamples"] == s["drained"] == s["observed"] == readers * n,
            "incomplete delivery")
    zero(s, "refused unresolved errors drops gaps mismatched duplicates broker_rejected")
    a = s["receiptAudit"]
    zero(a, "invalidReceipt invalidId duplicateId malformed brokerErrors probeErrors")
    require(all(type(a[k]) is int and a[k] >= 0 for k in ("applied", "written", "durable")),
            "invalid receipt count")
    require(a["strict"] is strict and a["applied"] + a["written"] + a["durable"] == n
            and a["applied"] == (0 if journaled else n), "receipt class")
    if strict:
        require(journaled and a["durable"] == n, "strict receipt downgrade")
    elapsed = s["actualDurationSecs"]
    require(0 < elapsed and math.isfinite(elapsed) and math.isclose(
        n / elapsed, s["achievedIngressRate"]), "ingress rate")
    if offered:
        require(n == seconds * offered and n / elapsed >= .95 * offered
                and s["steadyStateHealthy"] and s["send_lag"]["n"] == n,
                "unsteady or under-driven")
    if readers:
        require(s["min_reader_samples"] == n, "reader coverage")
    return n / elapsed


def tail_pass(s, limit):
    require(s["drainDebt"] == 0, "paced drain debt")
    for prefix, label in [("", "over"), ("worstReader", "worstReaderOver")]:
        key = "validSamples" if not prefix else (
            "worstReaderValidSamples150us" if limit == 150 else "worstReaderValidSamples")
        total, late = s[key], s[f"{label}{limit}us"]
        require(total > 0 and 0 <= late <= total, "tail sample balance")
        if prefix:
            require(total == s["acked"], "worst reader coverage")
        if 100 * late > total:
            return False
    return True


def check_sync(sync, head, strict):
    require(sync["isFenced"] is False and sync["syncFailures"] == 0 and
            sync["appendedThrough"] == head, "WAL health")
    if strict:
        require(sync["syncedThrough"] == sync["writtenThrough"] ==
                sync["submittedThrough"] == head, "strict WAL watermark")


def score(name, report, snap, seconds):
    (case,) = report["cases"]
    require(case["passed"] and case["id"] == scenario(name) and not case["failures"],
            "failed or unexpected benchmark")
    require(snap["complete"] and snap["case"] == case["id"], "missing broker metrics")
    m, t = snap["metrics"], snap["topicStats"]
    zero(m, "rejected deduplicated expired evicted checkpoint_failures snapshot_overruns")
    zero(m["instrumentation"]["queues"], "enqueue_rejected")
    zero(m["slow_clients"], "dropped_newest dropped_oldest coalesced disconnects")
    zero(m["wal"], "syncFailures fencedLanes")
    if name == "replay":
        out = replay_rates(case["details"]["replays"])
        head, readers = 50_000, 0
    else:
        readers = int(name[1:])
        ramp = case["details"]["steps"]
        require(ramp == report["legacy"]["ramp"][0]["steps"], "conflicting step reports")
        head = 0
        for s, offered in zip(ramp, steps(name), strict=True):
            rate = check_step(s, readers, name.startswith(("j", "d")), offered, seconds,
                              strict=strict_case(name))
            # The unthrottled driver first probes 2,048 writes per publisher.
            head += s["acked"] + (0 if offered else 4 * 2048)
        out = {"value": rate}
        if name.startswith("p"):
            out = {"value": 1000 * max(s[k]["p99_ms"] for k in ("latency", "worst_reader")),
                   "ingress": rate, "lag_us": s["send_lag"]["p99_ms"] * 1000}
    require(m["committed"] == t["committedOffset"] == head and m["enqueued"] == readers * head,
            "broker and client counts disagree")
    if name.startswith(("j", "d")):
        check_sync(t["durable"]["walSync"], head, strict_case(name))
    for label, limit in zip(("next", "stretch"), TARGETS[name]):
        if limit is not None:
            out[label] = tail_pass(s, limit) if name.startswith("p") else out["value"] >= limit
    return out


def check_reader(name, log):
    """Reject mixed or silently ignored reader settings before reporting a score."""
    count = 5 if name == "replay" else int(name[1:])
    kind = "replay" if name == "replay" else "sub"
    markers = [line for line in log.splitlines() if line.startswith("[batch-rx]")]
    require(markers == [f"[batch-rx] stress-bench-{kind}"] * count, "unexpected batch readers")


def check_profile(name, flags, log, report):
    if name == "replay":
        return
    readers = int(name[1:])
    if strict_case(name):
        require(f"[ramp] mode=durable subs={readers} strict=true receipt audit enabled" in
                log.splitlines() and report["environment"]["rampReceiptAudit"]["strict"] is True,
                "missing strict negotiation evidence")
    if "VOLTS_BENCH_READ_LOOPS" in flags:
        loops = min(readers, int(flags["VOLTS_BENCH_READ_LOOPS"]))
        require(log.splitlines().count(f"[receiver] {loops} dedicated read loops") == 1,
                "reader runtime setting not applied")
    if "VOLTS_BENCH_LOCAL_US" in flags and name.startswith("p"):
        period = flags["VOLTS_BENCH_LOCAL_US"]
        require(log.splitlines().count(f"[pacer] 1 local reactors at {period}us") >= 3,
                "missing publisher clock evidence")
    if "VOLTS_BENCH_FIXED_PER_PUBLISHER" in flags and not name.startswith("p"):
        per_writer = int(flags["VOLTS_BENCH_FIXED_PER_PUBLISHER"])
        require(log.splitlines().count(f"[fixed] {per_writer} messages per publisher") == 1,
                "fixed count not applied")
        step = report["cases"][0]["details"]["steps"][-1]
        require(step["acked"] == per_writer * 4, "wrong unpaced workload")


def run(args):
    args.out.mkdir(parents=True, exist_ok=False)
    files = {k: getattr(args, k).resolve(strict=True) for k in ("base", "candidate", "client")}
    hashes = {k: digest(p) for k, p in files.items()}
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("VOLTS_", "TOKIO_", "BROKER_CPUS", "PUBLISHER_CPUS", "RUST_LOG"))}
    flags = {"VOLTS_BENCH_CACHE_LAT": "1"}
    if args.owner_spin_us is not None:
        flags["VOLTS_TOPIC_OWNER_SPIN_US"] = str(args.owner_spin_us)
    if args.pulse_us is not None:
        flags["VOLTS_BENCH_PULSE_US"] = str(args.pulse_us)
    if args.client_workers is not None:
        flags["TOKIO_WORKER_THREADS"] = str(args.client_workers)
    if args.broker_workers is not None:
        flags["VOLTS_BENCH_BROKER_WORKERS"] = str(args.broker_workers)
    if args.batch_rx:
        flags["VOLTS_BENCH_BATCH_RX"] = "1"
    if args.poll_publish_us is not None:
        flags["VOLTS_BENCH_LOCAL_US"] = str(args.poll_publish_us)
    if args.read_loops is not None:
        flags["VOLTS_BENCH_READ_LOOPS"] = str(args.read_loops)
    if args.fixed_per_publisher is not None:
        flags["VOLTS_BENCH_FIXED_PER_PUBLISHER"] = str(args.fixed_per_publisher)
    if args.wal_segment_mib is not None:
        flags["VOLTS_WAL_SEGMENT_BYTES"] = str(args.wal_segment_mib << 20)
    if args.precise:
        flags["VOLTS_BENCH_PRECISE"] = "1"
    if args.pin_owner:
        flags["VOLTS_TOPIC_OWNER_PIN"] = "1"
    if args.specialized_wal:
        flags["VOLTS_T09"] = "on"
    trials = []
    for i in range(args.rounds):
        for j, name in enumerate(args.cases):
            order = ("base", "candidate")
            for side in (order[::-1] if (i + j) % 2 else order):
                trials.append((i + 1, name, side))
    manifest = dict(hashes=hashes, flags=flags, seconds=args.seconds, trials=trials)
    idle = getattr(args, "idle_query", False)
    if idle:
        manifest["candidateFlags"] = {"VOLTS_BENCH_IDLE_QUERY": "1"}
    manifest["caseFlags"] = {name: case_flags(name) for name in args.cases}
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    results = []
    for number, name, side in trials:
        label = f"{name}-{number}-{side}"
        folder = (args.out / label).resolve()
        folder.mkdir()
        report = folder / "report.json"
        cmd = [str(files["client"]), "--broker", str(files[side]), "--memory-profile",
               "desktop-8g", "--data-root", str(folder / "data"), "--publishers", "4",
               "--publisher-window-paced", "16384", "--publisher-window-unthrottled", "2048",
               "--label", label, "--json", str(report), "--scenarios", scenario(name)]
        if name == "replay":
            cmd += ["--replay-messages", "50000"]
        else:
            cmd += ["--subs", name[1:], "--modes", scenario(name).split(".")[1],
                    "--steps", ",".join(map(str, steps(name))), "--step-secs", str(args.seconds)]
        (folder / "command.json").write_text(json.dumps(cmd, indent=2))
        row = dict(name=name, side=side, round=number)
        try:
            with (folder / "log").open("wb") as log:
                proc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT,
                                      env={**env, **flags, **case_flags(name),
                                           **(manifest["candidateFlags"] if idle and side == "candidate" else {}),
                                           "VOLTS_BENCH_METRICS_DIR": str(folder)})
            require(proc.returncode == 0, f"exit {proc.returncode}")
            if idle and side == "candidate":
                require((folder / "log").read_text().splitlines().count("[Q22] idle session verified") == 1,
                        "missing negotiated idle session")
            if args.batch_rx:
                check_reader(name, (folder / "log").read_text())
            if args.precise and name.startswith("p"):
                lines = (folder / "log").read_text()
                require(lines.count("[pacer] timer slack 1 ns") >= 3
                        and "precision unavailable" not in lines, "clock setting not applied")
            snap = folder / f"report.{scenario(name)}.metrics.json"
            saved = json.loads(report.read_bytes())
            check_profile(name, flags, (folder / "log").read_text(), saved)
            row.update(score(name, saved, json.loads(snap.read_bytes()), args.seconds))
        except (KeyError, IndexError, OSError, ValueError, TypeError, ArithmeticError) as exc:
            row["error"] = str(exc)
        print(label, row, flush=True)
        results.append(row)
        with (args.out / "results.jsonl").open("a") as f:
            print(json.dumps(row), file=f)
    require(hashes == {k: digest(p) for k, p in files.items()}, "binary changed")
    for name in args.cases:
        pairs = [[r for r in results if r["name"] == name and r["side"] == k]
                 for k in ("base", "candidate")]
        if any("error" in r for group in pairs for r in group):
            print(name, "incomplete pair, comparison withheld")
            continue
        medians = [statistics.median(r["value"] for r in group) for group in pairs]
        print(name, "base and candidate medians", *medians,
              "candidate Next passes", sum(r["next"] for r in pairs[1]), "/", args.rounds)
    return int(any("error" in r or (r["side"] == "candidate" and not r["next"]) for r in results))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("base", "candidate", "client", "out"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--idle-query", action="store_true",
                        help="Q22 candidate holds one negotiated, inactive query session")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--specialized-wal", action="store_true")
    clocks = parser.add_mutually_exclusive_group()
    clocks.add_argument("--poll-publish-us", type=int, choices=range(1, 101), metavar="1..100",
                        help="poll a dedicated loopback publisher runtime, consumes one CPU")
    parser.add_argument("--read-loops", type=int, choices=range(11), metavar="0..10",
                        help="dedicated polling runtimes, capped at subscriber count, default off")
    parser.add_argument("--wal-segment-mib", type=int, choices=(8, 16, 32, 64, 128, 256))
    parser.add_argument("--fixed-per-publisher", type=int,
                        metavar="N", help="unpaced ramp writes per publisher, 2048..10000000")
    clocks.add_argument("--pulse-us", type=int, choices=range(1, 101), metavar="1..100",
                        help="share a wake-up across publishers with this sleep interval in microseconds")
    parser.add_argument("--client-workers", type=int, choices=range(1, 257), metavar="N")
    parser.add_argument("--broker-workers", type=int, choices=range(1, 257), metavar="N")
    parser.add_argument("--batch-rx", action="store_true",
                        help="use the buffered local JSON reader for ramp subscribers and replay")
    parser.add_argument("--precise", action="store_true",
                        help="set 1 ns Linux timer slack on the shared pacer thread only")
    parser.add_argument("--pin-owner", action="store_true", help="pin dedicated topic owners to guest CPUs")
    parser.add_argument("--owner-spin-us", type=int, choices=range(33))
    parser.add_argument("--cases", nargs="+", choices=TARGETS, default=list(DEFAULT_CASES),
                        help="d1 and d10 add strict local DURABLE receipt checks")
    options = parser.parse_args()
    if options.fixed_per_publisher is not None and not 2048 <= options.fixed_per_publisher <= 10_000_000:
        parser.error('--fixed-per-publisher requires 2048 to 10000000 writes')
    if options.precise and not options.pulse_us:
        parser.error("--precise requires --pulse-us")
    if min(options.rounds, options.seconds) < 1 or len(set(options.cases)) != len(options.cases):
        parser.error("use positive rounds and seconds and unique scenarios")
    sys.exit(run(options))
