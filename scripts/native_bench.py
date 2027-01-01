#!/usr/bin/env python3
"""Run and independently audit opt-in, loopback, paired codec workloads.

Evidence is local and preliminary. An invalid round is retained, never retried
or dropped from the denominator. No result from this driver qualifies a release.
"""
import argparse
import csv
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "spec/sbe/v1"
NS = 1_000_000_000
PROTOCOL = {"json": "flux.json.v1", "sbe": "flux.sbe.v1", "protobuf": "flux.protobuf.v1"}
FLOORS = {"APPLIED": 0, "WRITTEN": 1, "DURABLE": 2}


def expected(i):
    """Independent logical stream. Integers on the JSON wire remain strings."""
    return {
        "symbol": f"Q{i % 64:03d}",
        "price": f"{100 + i // 10_000}.{i % 10_000:04d}",
        "size": str((1 << 53) + i),
        "eventTime": str(1710000000123456789 + i),
        "status": ("OPEN", "FILLED", "CANCELED", "REJECTED")[i % 4],
    }


def audit(plan, observed, stats):
    """Compare original scheduled IDs and all fields, independently per reader."""
    n, rate, readers = plan["rows"], plan["rate"], plan["readers"]
    codec, replay = plan["codec"], plan["replay"]
    reasons = set()

    def check(ok, label):
        if not ok:
            reasons.add(label)

    try:
        check(observed["codec"] == codec and observed["protocol"] == PROTOCOL[codec], "capability")
        check(observed["fingerprint"] == stats["fingerprint"]
              and observed["generation"] == stats["generation"], "layout")
        check(stats["committedOffset"] == n and stats["sowRows"] == min(n, 64), "watermark")
        check(stats["slowReaders"] == 0 and stats["heldBytes"] == 0, "reader budget")
        check(stats["replayRows"] == (n * readers if replay else 0)
              and stats["liveRows"] == (0 if replay else n * readers), "delivery denominator")
        for arm in PROTOCOL:
            check(stats[f"{arm}Inputs"] == (n if arm == codec else 0), "unexpected input codec")
        if codec != "json":
            check(stats["jsonConversions"] == 0, "hidden JSON conversion")
        else:
            check(n <= stats["jsonConversions"] <= n * readers, "conversion count")

        acks = observed["receipts"]
        check(len(acks) == n, "receipt denominator")
        # Track lag from the original schedule. A late generator does not
        # earn a later target or get to shorten the required sequence.
        max_lag = max(10_000_000, n * NS // rate // 20)
        for i, ack in enumerate(acks, 1):
            check(ack["id"] == ack["offset"] == ack["version"] == i and not ack["duplicate"],
                  "receipt identity")
            check(FLOORS[ack["floor"]] >= FLOORS[plan["floor"]], "unsafe receipt")
            due = observed["baseNs"] + (i - 1) * NS // rate
            check(ack["dueNs"] == due and due <= ack["sendNs"] <= ack["ackNs"], "schedule")
            check(ack["sendNs"] - due <= max_lag, "under-driven generator")

        check([r["reader"] for r in observed["readers"]] == list(range(readers)), "missing reader")
        for reader in observed["readers"]:
            check(reader["markers"] == ([["REPLAY_BEGIN", n], ["REPLAY_END", n]] if replay else []),
                  "replay cut")
            check(len(reader["rows"]) == n, "delivery denominator")
            state = {}
            for i, row in enumerate(reader["rows"], 1):
                want = expected(i)
                check(row["offset"] == row["version"] == i and
                      row["dseq"] == i + int(replay and codec == "json"), "delivery identity")
                check(row["key"] == want["symbol"] and row["data"] == want, "business fields")
                check(row["receiveNs"] >= (observed["replayStartNs"] if replay else acks[i-1]["sendNs"]),
                      "delivery clock")
                state[row["key"]] = row["data"]
            check(state == {expected(i)["symbol"]: expected(i) for i in range(1, n+1)}, "final state")
        every = plan["sampleEvery"]
        check([s["id"] for s in observed["samples"]] == (list(range(every, n+1, every)) if every else []),
              "trace denominator")
        for label in ["generationCpuNs", "serializationCpuNs", "clientCpuNs"]:
            check(isinstance(observed[label], int) and observed[label] >= 0, "missing CPU timing")
        for pair in [observed["publisherBytes"], *(r["bytes"] for r in observed["readers"])]:
            check(len(pair) == 2 and all(x > 0 for x in pair), "missing wire bytes")
    except (KeyError, IndexError, ValueError, TypeError) as error:
        reasons.add(f"incomplete evidence: {error}")
    return sorted(reasons)


def distribution(times):
    values = sorted(times)
    result = {"count": len(values)}
    for pct in (50, 90, 95, 99, 100):
        result[f"p{pct}Ns"] = values[(len(values) * pct + 99) // 100 - 1]
    result["p999Ns"] = values[(len(values) * 999 + 999) // 1000 - 1]
    for micros in (150, 400):
        result[f"over{micros}us"] = sum(t > micros * 1000 for t in values)
    for ms in (1, 5, 10, 50, 100):
        result[f"over{ms}ms"] = sum(t > ms * 1_000_000 for t in values)
    return result


def latencies(observed):
    acks = observed["receipts"]
    yield "ack", distribution(a["ackNs"] - a["dueNs"] for a in acks)
    for reader in observed["readers"]:
        # Replay samples measure progress from the replay request, never
        # from the original publication which may be arbitrarily old.
        yield f'reader-{reader["reader"]}', distribution(
            row["receiveNs"] - (observed["replayStartNs"] or ack["dueNs"])
            for row, ack in zip(reader["rows"], acks)
        )


def reserve_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    return sock


def stats(port, *, include_trace=False):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request("GET", "/admin/v1/stats?topic=quotes")
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"stats HTTP {response.status}")
        report = json.loads(response.read())
        topic = report["topics"][0]
        if include_trace:
            # Stage histograms drain when read. Capture them with this request.
            topic["matchedStageTrace"] = report["matchedStageTrace"]
        return topic
    finally:
        conn.close()


def process(pid, *, precise=False):
    proc = Path(f"/proc/{pid}")
    fields = (proc / "stat").read_text().split(") ", 1)[1].split()
    result = {"userTicks": int(fields[11]), "systemTicks": int(fields[12]),
              "rssPages": int(fields[21]), "clockTicksPerSec": os.sysconf("SC_CLK_TCK")}
    if precise:
        # Linux process CPU clock covers all broker threads, including short
        # runs that fall below the resolution of /proc process ticks.
        import ctypes
        clock = ctypes.c_int()
        error = ctypes.CDLL(None).clock_getcpuclockid(pid, ctypes.byref(clock))
        if error:
            raise OSError(error, os.strerror(error))
        result["cpuNs"] = time.clock_gettime_ns(clock.value)
    return result


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def summarize(folder, plan):
    recorded = json.loads((folder / "plan.json").read_text())
    if any(recorded.get(k) != value for k, value in plan.items()):
        return {"invalid": ["trial differs from frozen plan"]}
    counters = json.loads((folder / "counters.json").read_text())
    raw = json.loads((folder / "raw.json").read_text())
    reasons = audit(plan, raw, counters["final"])
    if reasons and reasons != ["under-driven generator"]:
        return {"invalid": reasons}
    # Keep the actual tails even when the timing gate fails. No under-driven
    # observation is allowed to contribute to the paired comparison.
    return {"invalid": reasons, "distributions": dict(latencies(raw)),
            "clientCpuNs": raw["clientCpuNs"], "generationCpuNs": raw["generationCpuNs"],
            "serializationCpuNs": raw["serializationCpuNs"],
            "brokerTicks": sum(counters["after"][k] - counters["before"][k]
                               for k in ("userTicks", "systemTicks")),
            "wireBytes": sum(raw["publisherBytes"]) + sum(sum(r["bytes"]) for r in raw["readers"])}


def run(folder, binaries, plan):
    folder.mkdir()
    with reserve_port() as ws, reserve_port() as admin:
        ws_port = ws.getsockname()[1]
        admin_port = admin.getsockname()[1]
    broker = [
        str(binaries / "volts-broker"), "--ws-bind", f"127.0.0.1:{ws_port}",
        "--admin-bind", f"127.0.0.1:{admin_port}", "--codec-registry", "--enable-protobuf", "--native-mixed",
        "--topic-manifest", str(SPEC / "quote.yaml"), "--codec-layout", str(SPEC / "quote.layout.json"),
    ]
    driver = [
        str(binaries / "examples/native_bench"), "--url", f"ws://127.0.0.1:{ws_port}/v1/ws",
        "--codec", plan["codec"], "--rows", str(plan["rows"]), "--rate", str(plan["rate"]),
        "--readers", str(plan["readers"]), "--sample-every", str(plan["sampleEvery"]),
    ]
    if plan["replay"]:
        driver.append("--replay")
    observer = "brokerSampleEvery" in plan
    recorded = {**plan, "broker": broker, "client": driver}
    env = None
    if observer:
        # Trace only the broker. Inherited VOLTS_* settings could enable
        # unrelated instrumentation or change the broker's effective options.
        env = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
        recorded["brokerEnv"] = {"VOLTS_STAGE_TRACE_SAMPLE_EVERY": str(plan["brokerSampleEvery"])}
    write_json(folder / "plan.json", recorded)
    with (folder / "broker.log").open("w") as log, subprocess.Popen(
        broker, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
        env={**env, **recorded["brokerEnv"]} if observer else None
    ) as child:
        try:
            for _ in range(200):
                if child.poll() is not None:
                    raise RuntimeError("broker exited before readiness")
                try:
                    initial = stats(admin_port, include_trace=observer)
                    break
                except ConnectionError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("no admin readiness")
            before = process(child.pid, precise=observer)
            with (folder / "client.log").open("w") as err, (folder / "raw.json").open("w") as out:
                trial = subprocess.run(driver, stdout=out, stderr=err, cwd=ROOT, env=env,
                                       timeout=45 + plan["rows"] / plan["rate"])
            after = process(child.pid, precise=observer)
            final = stats(admin_port, include_trace=observer)
            write_json(folder / "counters.json", dict(initial=initial, final=final, before=before, after=after))
            trial.check_returncode()
            return summarize(folder, plan)
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()


def plans(options):
    for replay in (False, True):
        for codec in ("sbe", "protobuf"):
            # Include confirmation after a sampled run. Tracing is a separate
            # configuration, never mixed into an unsampled throughput result.
            for round_id, pair in enumerate(("AA", "AB", "BA", "AB")):
                for arm in pair:
                    yield {"round": round_id, "pair": pair, "candidate": codec,
                           "codec": "json" if arm == "A" else codec, "replay": replay,
                           "rows": options.rows, "rate": options.rate, "readers": options.readers,
                           "sampleEvery": options.sample_every if round_id == 2 else 0, "floor": "APPLIED"}


def compare(schedule, results):
    """Retain failed pairs. Compare sampled client CPU with both unsampled neighbors."""
    groups = []
    for start in range(0, len(schedule), 8):
        trials = results[start:start+8]
        meta = schedule[start]
        invalid = [start+i for i, r in enumerate(trials) if r["invalid"]]
        summary = {"candidate": meta["candidate"], "replay": meta["replay"],
                   "firstTrial": start, "planned": 8, "invalid": invalid}
        if not invalid and len(trials) == 8:
            cpu = [item["clientCpuNs"] for item in trials]
            summary["aaCpuDifferenceNs"] = cpu[1] - cpu[0]
            summary["sampledMinusUnsampledNs"] = {
                "json": [cpu[5] - cpu[2], cpu[5] - cpu[6]],
                meta["candidate"]: [cpu[4] - cpu[3], cpu[4] - cpu[7]],
            }
        groups.append(summary)
    return groups


def audit_saved(folder):
    schedule = json.loads((folder / "manifest.json").read_text())["plan"]
    if len(schedule) != 32:
        raise ValueError("expected a complete 32-trial schedule")
    results = []
    for index, plan in enumerate(schedule):
        trial = folder / f"{index:03}"
        try:
            result = summarize(trial, plan)
            previous = json.loads((trial / "audit.json").read_text())["invalid"]
            # A new analysis cannot overwrite or reverse a prior invalid verdict.
            result["invalid"] = sorted(set(result["invalid"] + previous))
        except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
            result = {"invalid": [str(error)]}
        results.append(result)
    print(json.dumps({"trials": results, "comparisons": compare(schedule, results)}, indent=2))
    return int(any(r["invalid"] for r in results))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--binaries", type=Path, default=ROOT / "target/release")
    cli.add_argument("--rows", type=int, default=200)
    cli.add_argument("--rate", type=int, default=100)
    cli.add_argument("--readers", type=int, default=1)
    cli.add_argument("--sample-every", type=int, default=10)
    cli.add_argument("--audit", action="store_true", help="recheck an existing trial directory and print JSON")
    options = cli.parse_args()
    if options.audit:
        return audit_saved(options.out)
    if not (1 <= options.sample_every <= options.rows and 1 <= options.readers <= 64
            and options.readers * options.rows <= 1_000_000 and 1 <= options.rate <= 1_000_000):
        cli.error("invalid dimensions or sample interval")
    options.out.mkdir(parents=True, exist_ok=False)
    binaries = options.binaries.resolve()
    files = [binaries / "volts-broker", binaries / "examples/native_bench",
             SPEC / "quote.yaml", SPEC / "quote.layout.json", Path(__file__),
             ROOT / "crates/volts-broker/examples/native_bench.rs", ROOT / "bench/codec_cpu.rs", ROOT / "Cargo.lock"]
    schedule = list(plans(options))
    manifest = {
        "command": sys.argv, "plan": schedule, "host": platform.uname()._asdict(),
        "cpuAffinity": sorted(os.sched_getaffinity(0)),
        "git": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "dirty": subprocess.check_output(["git", "status", "--short"], cwd=ROOT, text=True).splitlines(),
        "sha256": {str(f): hashlib.sha256(f.read_bytes()).hexdigest() for f in files},
        "scope": "preliminary loopback; unqualified for release or capacity",
    }
    write_json(options.out / "manifest.json", manifest)
    failures = 0
    results = []
    with (options.out / "metrics.csv").open("w", newline="") as report:
        writer = None
        for index, plan in enumerate(schedule):
            folder = options.out / f"{index:03}"
            try:
                result = run(folder, binaries, plan)
            except (OSError, RuntimeError, ValueError, IndexError, KeyError, TypeError, subprocess.SubprocessError) as err:
                result = {"invalid": [str(err)]}
            results.append(result)
            write_json(folder / "audit.json", result)
            print(index, plan["codec"], "replay" if plan["replay"] else "live", result["invalid"] or "complete", flush=True)
            failures += int(bool(result["invalid"]))
            for endpoint, metrics in result.get("distributions", {"invalid": {}}).items():
                summary = {k: result.get(k) for k in ("clientCpuNs", "generationCpuNs", "serializationCpuNs", "brokerTicks", "wireBytes")}
                row = {"trial": index, **plan, "endpoint": endpoint, **metrics, **summary,
                       "invalid": " | ".join(result["invalid"])}
                if writer is None:
                    writer = csv.DictWriter(report, fieldnames=list({**row, **distribution([0])}))
                    writer.writeheader()
                writer.writerow(row)
            report.flush()
    write_json(options.out / "comparisons.json", compare(schedule, results))
    print(f"{failures}/{len(schedule)} invalid trials. No release or capacity decision.")
    return int(failures > 0)


if __name__ == "__main__":
    sys.exit(main())
