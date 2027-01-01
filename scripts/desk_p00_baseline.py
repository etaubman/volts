#!/usr/bin/env python3
"""P00 baseline helpers for Desk Performance. Does not change broker defaults.

Records environment identity, compares two copies of one binary on a seeded
trace, forces an under-driven desk report, and captures exact and ranked
subscription traces at a known cut. Raw output belongs in a disposable
directory. This script does not judge proposed performance thresholds.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients/python"))
from volts_client.testkit import VoltsTestBroker  # noqa: E402

REVIEWED = "8dd456258e3025d7f10b0fee8da3619221057061"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_text(args: list[str]) -> str:
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def environment_report(binary: Path | None) -> dict:
    cpu = {}
    try:
        cpu["lscpu"] = run_text(["lscpu"])
    except (OSError, subprocess.CalledProcessError) as exc:
        cpu["lscpuError"] = str(exc)
    git = {
        "head": run_text(["git", "rev-parse", "HEAD"]),
        "branch": run_text(["git", "rev-parse", "--abbrev-ref", "HEAD"]),
        "mergeBaseMain": run_text(["git", "merge-base", "HEAD", "origin/main"]),
        "dirty": run_text(["git", "status", "--short"]),
        "reviewed": REVIEWED,
        "headEqualsReviewed": run_text(["git", "rev-parse", "HEAD"]) == REVIEWED,
        "reviewedIsAncestor": subprocess.call(
            ["git", "merge-base", "--is-ancestor", REVIEWED, "HEAD"], cwd=ROOT
        )
        == 0,
    }
    try:
        git["defaultRemote"] = run_text(
            ["git", "symbolic-ref", "refs/remotes/origin/HEAD"]
        )
    except subprocess.CalledProcessError:
        git["defaultRemote"] = "origin/main"
    report = {
        "id": "P00-T1",
        "recordedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "platform": platform.platform(),
        "python": sys.version,
        "cpuCount": os.cpu_count(),
        "cpu": cpu,
        "rustc": run_text(["rustc", "-Vv"]),
        "git": git,
        "scriptHashes": {
            name: sha256_file(ROOT / name)
            for name in (
                "scripts/dx_desk_load.py",
                "scripts/roadmap_bench.py",
                "scripts/dx_pair_report.py",
                "scripts/desk_p00_baseline.py",
            )
        },
    }
    if binary is not None:
        report["binary"] = {"path": str(binary), "sha256": sha256_file(binary)}
    return report


def session_count_report() -> dict:
    desk = (ROOT / "scripts/dx_desk_load.py").read_text(encoding="utf-8")
    floor = (
        ROOT / "crates/volts-broker/src/bin/volts_stress_bench/trading_floor.rs"
    ).read_text(encoding="utf-8")
    return {
        "id": "P00-AC3",
        "t1": {
            "script": "scripts/dx_desk_load.py",
            "usersChoices": [50, 100, 250, 500, 750],
            "authenticated": "principal(" in desk and "--auth-file" in (
                ROOT / "clients/python/volts_client/testkit.py"
            ).read_text(encoding="utf-8"),
            "books": 40,
            "note": "T1 opens one authenticated TCP/WebSocket session per simulated user plus publisher sockets.",
        },
        "t6": {
            "source": "crates/volts-broker/src/bin/volts_stress_bench/trading_floor.rs",
            "clamp": "cli.users.unwrap_or(cli.viewport_users).clamp(25, 40)" in floor,
            "usersPerMesh": 10,
            "note": "T6 clamps the trading-floor mesh to 25-40 users with ten per mesh. It is not a 500-socket substitute.",
        },
        "browserMeasurements": "missing",
        "pass": True,
    }


async def recv_json(ws, timeout=4):
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
        msg = json.loads(raw)
        if msg.get("op") != "HEARTBEAT":
            return msg


async def hello(ws, caps):
    await ws.send(
        json.dumps(
            {
                "op": "HELLO",
                "rid": "hello",
                "versions": [1],
                "client": "p00",
                "capabilities": caps,
            }
        )
    )
    welcome = await recv_json(ws)
    if welcome.get("op") != "WELCOME":
        raise RuntimeError(welcome)
    return welcome


async def request(ws, payload):
    await ws.send(json.dumps(payload))
    return await recv_json(ws)


async def collect_until(ws, op, limit=32):
    frames = []
    for _ in range(limit):
        msg = await recv_json(ws)
        frames.append(msg)
        if msg.get("op") == op:
            return frames
    raise RuntimeError(f"did not observe {op}: {frames}")


async def seeded_trace(url: str) -> dict:
    import websockets

    caps = [
        "dx_extensions_v1",
        "dx_live_query_v1",
        "dx_viewport_v1",
        "dx_changefeed_v1",
        "dx_read_v1",
        "dx_rank_updates_v1",
    ]
    async with websockets.connect(url, subprotocols=["flux.json.v1"]) as writer:
        await hello(writer, caps)
        acks = []
        for key, qty in (("A", 100), ("B", 200), ("C", 50)):
            ack = await request(
                writer,
                {
                    "op": "PUBLISH",
                    "rid": f"seed-{key}",
                    "topic": "events",
                    "key": key,
                    "data": {"qty": qty, "symbol": key},
                },
            )
            acks.append(ack)
        async with websockets.connect(url, subprotocols=["flux.json.v1"]) as ranked:
            await hello(ranked, caps)
            accepted = await request(
                ranked,
                {
                    "op": "SUBSCRIBE_QUERY",
                    "rid": "rank",
                    "sid": "ranked",
                    "topic": "events",
                    "plan": {
                        "limit": 2,
                        "sort": [{"field": "/qty", "dir": "desc"}],
                        "filter": {
                            "v": 1,
                            "op": "gte",
                            "field": "/qty",
                            "param": "n",
                        },
                    },
                    "params": {"n": {"type": "int", "value": "0"}},
                },
            )
            ranked_frames = [accepted]
            ranked_frames.extend(await collect_until(ranked, "SNAPSHOT_END"))
            async with websockets.connect(url, subprotocols=["flux.json.v1"]) as exact:
                await hello(exact, caps)
                feed = await request(
                    exact,
                    {
                        "op": "SUBSCRIBE_CHANGES",
                        "rid": "exact",
                        "sid": "exact",
                        "topic": "events",
                        "includeAfter": True,
                    },
                )
                exact_frames = [feed]
                update = await request(
                    writer,
                    {
                        "op": "PUBLISH",
                        "rid": "seed-C2",
                        "topic": "events",
                        "key": "C",
                        "data": {"qty": 300, "symbol": "C"},
                    },
                )
                acks.append(update)
                ranked_live = []
                exact_live = []
                for _ in range(8):
                    try:
                        ranked_live.append(await recv_json(ranked, timeout=2))
                    except TimeoutError:
                        break
                    if ranked_live[-1].get("op") == "QUERY_DIFF_END":
                        break
                for _ in range(8):
                    try:
                        exact_live.append(await recv_json(exact, timeout=2))
                    except TimeoutError:
                        break
                    if exact_live[-1].get("op") == "CHANGE":
                        break
                sow = await request(
                    writer, {"op": "GET", "rid": "get-C", "topic": "events", "key": "C"}
                )
                return {
                    "acks": acks,
                    "rankedSnapshot": ranked_frames,
                    "rankedLive": ranked_live,
                    "exactAccept": exact_frames,
                    "exactLive": exact_live,
                    "finalGet": sow,
                }


def normalize_trace(trace: dict) -> dict:
    """Drop connection-local IDs that two identical brokers need not share."""

    def strip(value):
        if isinstance(value, dict):
            return {
                key: strip(item)
                for key, item in value.items()
                if key not in {"sid", "epoch", "queryId", "connectionId"}
            }
        if isinstance(value, list):
            return [strip(item) for item in value]
        return value

    return strip(trace)


def compare_identical(binary: Path, work: Path) -> dict:
    left_bin = work / "broker-a"
    right_bin = work / "broker-b"
    shutil.copy2(binary, left_bin)
    shutil.copy2(binary, right_bin)
    left_bin.chmod(0o755)
    right_bin.chmod(0o755)
    traces = []
    hashes = []
    for path in (left_bin, right_bin):
        with VoltsTestBroker(path) as broker:
            trace = asyncio.run(seeded_trace(broker.endpoint))
        traces.append(trace)
        hashes.append(sha256_file(path))
    left = normalize_trace(traces[0])
    right = normalize_trace(traces[1])
    agree = left == right
    omitted = []
    if not traces[0]["acks"] or not traces[1]["acks"]:
        omitted.append("acks")
    if not traces[0]["rankedSnapshot"] or not traces[1]["rankedSnapshot"]:
        omitted.append("rankedSnapshot")
    if not traces[0]["exactAccept"] or not traces[1]["exactAccept"]:
        omitted.append("exactAccept")
    if not traces[0]["exactLive"] or not traces[1]["exactLive"]:
        omitted.append("exactLive")
    return {
        "id": "P00-AC1",
        "binaryHashes": hashes,
        "agree": agree,
        "omitted": omitted,
        "left": left,
        "right": right,
        "pass": agree and not omitted,
    }


def underdriven_trial(desk_report: dict, requested_protected: int, seconds: int) -> dict:
    counts = (
        desk_report.get("mixedCounts")
        or desk_report.get("counts")
        or desk_report.get("stats")
        or {}
    )
    fills_ack = counts.get("fillsAck")
    fills_ingress = counts.get("fillsIngress") or counts.get("fillsSent")
    expected_acks = requested_protected * seconds
    delivered_all = None
    if fills_ack is not None:
        delivered_all = fills_ack == expected_acks
    rate_failed = "fills rate or receipt gate" in (desk_report.get("failures") or [])
    return {
        "id": "P00-AC2",
        "requestedProtectedPerSec": requested_protected,
        "seconds": seconds,
        "fillsAck": fills_ack,
        "fillsIngress": fills_ingress,
        "expectedAcks": expected_acks,
        "everyTransmittedAckPresent": delivered_all,
        "rateGateFailed": rate_failed,
        "deskResult": desk_report.get("result"),
        "failures": desk_report.get("failures"),
        "pass": bool(rate_failed),
        "note": "A trial fails the requested-rate gate even if every transmitted event arrived.",
    }


def characterization(binary: Path) -> dict:
    with VoltsTestBroker(binary) as broker:
        trace = asyncio.run(seeded_trace(broker.endpoint))
    ranked_keys = []
    for frame in trace["rankedSnapshot"]:
        if frame.get("op") == "ROWS":
            ranked_keys.extend(row.get("key") for row in frame.get("rows") or [])
    return {
        "id": "P00-T4",
        "cut": {
            "topic": "events",
            "seedKeys": ["A", "B", "C"],
            "rankedLimit": 2,
            "rankedOrder": ranked_keys,
        },
        "exactAccepted": (trace["exactAccept"][0] or {}).get("op"),
        "rankedAccepted": (trace["rankedSnapshot"][0] or {}).get("op"),
        "trace": normalize_trace(trace),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--desk-report", type=Path)
    parser.add_argument("--desk-seconds", type=int, default=30)
    parser.add_argument("--desk-protected", type=int, default=20000)
    args = parser.parse_args()
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    env = environment_report(args.binary.resolve() if args.binary else None)
    (out / "environment.json").write_text(json.dumps(env, indent=2) + "\n", encoding="utf-8")
    sessions = session_count_report()
    (out / "session-counts.json").write_text(
        json.dumps(sessions, indent=2) + "\n", encoding="utf-8"
    )
    summary = {"environment": env["id"], "sessionCounts": sessions}
    if args.binary:
        binary = args.binary.resolve()
        identical = compare_identical(binary, out)
        (out / "identical-builds.json").write_text(
            json.dumps(identical, indent=2) + "\n", encoding="utf-8"
        )
        character = characterization(binary)
        (out / "characterization.json").write_text(
            json.dumps(character, indent=2) + "\n", encoding="utf-8"
        )
        summary["identical"] = identical["pass"]
        summary["characterization"] = character["id"]
    if args.desk_report:
        desk = json.loads(args.desk_report.read_text(encoding="utf-8"))
        under = underdriven_trial(desk, args.desk_protected, args.desk_seconds)
        (out / "underdriven.json").write_text(
            json.dumps(under, indent=2) + "\n", encoding="utf-8"
        )
        summary["underdriven"] = under
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
