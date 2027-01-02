#!/usr/bin/env python3
"""Paired Track C screen: exact live queries versus opted-in latest-state batches."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import statistics
import subprocess
import time
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parents[1]


async def hello(ws, caps):
    await ws.send(json.dumps({
        "op": "HELLO", "rid": "h", "versions": [1], "client": "p11-pair", "capabilities": caps,
    }))
    while True:
        frame = json.loads(await ws.recv())
        if frame.get("op") == "WELCOME":
            return frame
        if frame.get("op") == "ERROR":
            raise RuntimeError(frame)


async def call(ws, req):
    await ws.send(json.dumps(req))
    while True:
        frame = json.loads(await ws.recv())
        if frame.get("rid") == req["rid"]:
            return frame


async def drain_snapshot(ws):
    while True:
        frame = json.loads(await ws.recv())
        if frame.get("op") == "SNAPSHOT_END":
            return
        if frame.get("op") == "ERROR":
            raise RuntimeError(frame)


async def collect(ws, stop_at, latest):
    messages = 0
    rows = 0
    last_qty = None
    ages = []
    pending = {}
    while time.perf_counter() < stop_at or last_qty != 200:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=0.05)
        except asyncio.TimeoutError:
            if time.perf_counter() >= stop_at and last_qty == 200:
                break
            if time.perf_counter() >= stop_at + 1.0:
                break
            continue
        frame = json.loads(raw)
        op = frame.get("op")
        if op in {"HEARTBEAT", "ACCEPTED", "SNAPSHOT_BEGIN", "ROWS", "SNAPSHOT_END"}:
            continue
        now = time.perf_counter()
        if latest and op == "QUERY_DIFF_BATCH":
            messages += 1
            for row in frame.get("upserts") or []:
                rows += 1
                qty = row.get("data", {}).get("qty")
                if isinstance(qty, int):
                    last_qty = qty
                    started = pending.pop(qty, None)
                    if started is not None:
                        ages.append((now - started) * 1000)
        elif not latest and op == "QUERY_DIFF_BEGIN":
            messages += 1
        elif not latest and op == "UPSERT":
            rows += 1
            qty = frame.get("data", {}).get("qty")
            if isinstance(qty, int):
                last_qty = qty
                started = pending.pop(qty, None)
                if started is not None:
                    ages.append((now - started) * 1000)
        elif op == "ERROR":
            raise RuntimeError(frame)
    return {
        "messages": messages,
        "rows": rows,
        "lastQty": last_qty,
        "p99AgeMs": percentile(ages, 0.99) if ages else None,
        "samples": len(ages),
        "pending": pending,
    }


def percentile(values, q):
    ordered = sorted(values)
    if not ordered:
        return None
    index = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return ordered[index]


def start_broker(binary, port, latest):
    args = [
        binary,
        "--ws-bind", f"127.0.0.1:{port}",
        "--admin-bind", f"127.0.0.1:{port + 1}",
        "--dx-commit-wake",
    ]
    if latest:
        args += ["--dx-view-batches", "--dx-replaceable-topic", "orders"]
    return subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


async def one_arm(port, latest):
    url = f"ws://127.0.0.1:{port}/v1/ws"
    caps = ["dx_extensions_v1", "dx_live_query_v1", "dx_view_batch_v1"]
    async with websockets.connect(url, max_size=2**23) as writer, websockets.connect(url, max_size=2**23) as reader:
        await hello(writer, caps)
        welcome = await hello(reader, caps)
        if latest and welcome.get("extensions", {}).get("dx_view_batch_v1", {}).get("version") != 1:
            raise RuntimeError(welcome)
        ack = await call(writer, {"op": "PUBLISH", "rid": "seed-a", "topic": "orders", "key": "A", "data": {"qty": 0}})
        if ack.get("op") != "ACK":
            raise RuntimeError(ack)
        ack = await call(writer, {"op": "PUBLISH", "rid": "seed-b", "topic": "orders", "key": "B", "data": {"qty": 1}})
        if ack.get("op") != "ACK":
            raise RuntimeError(ack)
        sub = {
            "op": "SUBSCRIBE_QUERY", "rid": "q", "sid": "market", "topic": "orders",
            "plan": {"limit": 2, "sort": [{"field": "/qty", "dir": "desc"}]},
        }
        if latest:
            sub.update({"delivery": "latest", "scope": "replaceable_state", "periodMs": 250})
        accepted = await call(reader, sub)
        if accepted.get("op") != "ACCEPTED":
            raise RuntimeError(accepted)
        await drain_snapshot(reader)
        pending_times = {}
        collector = asyncio.create_task(collect_with_pending(reader, latest, pending_times))
        for qty in range(1, 201):
            pending_times[qty] = time.perf_counter()
            ack = await call(writer, {
                "op": "PUBLISH", "rid": f"w{qty}", "topic": "orders", "key": "A", "data": {"qty": qty},
            })
            if ack.get("op") != "ACK":
                raise RuntimeError(ack)
        result = await collector
        result["arm"] = "latest" if latest else "exact"
        return result


async def collect_with_pending(ws, latest, pending):
    messages = 0
    rows = 0
    last_qty = None
    ages = []
    deadline = time.perf_counter() + 3.0
    while time.perf_counter() < deadline:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=0.05)
        except asyncio.TimeoutError:
            if last_qty == 200 and time.perf_counter() > deadline - 2.5:
                break
            continue
        frame = json.loads(raw)
        op = frame.get("op")
        now = time.perf_counter()
        if latest and op == "QUERY_DIFF_BATCH":
            messages += 1
            for row in frame.get("upserts") or []:
                rows += 1
                qty = row.get("data", {}).get("qty")
                if isinstance(qty, int):
                    last_qty = qty
                    started = pending.get(qty)
                    if started is not None:
                        ages.append((now - started) * 1000)
        elif not latest and op == "QUERY_DIFF_BEGIN":
            messages += 1
        elif not latest and op == "UPSERT":
            rows += 1
            qty = frame.get("data", {}).get("qty")
            if isinstance(qty, int):
                last_qty = qty
                started = pending.get(qty)
                if started is not None:
                    ages.append((now - started) * 1000)
        if last_qty == 200 and latest and time.perf_counter() > deadline - 2.6:
            # Keep reading until the final version arrives, then allow one period.
            deadline = min(deadline, time.perf_counter() + 0.3)
    return {
        "messages": messages,
        "rows": rows,
        "lastQty": last_qty,
        "p99AgeMs": percentile(ages, 0.99) if ages else None,
        "maxAgeMs": max(ages) if ages else None,
        "samples": len(ages),
    }


async def run_round(binary, base_port, latest):
    proc = start_broker(binary, base_port, latest)
    try:
        await asyncio.sleep(0.3)
        return await one_arm(base_port, latest)
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    rounds = []
    port = 18080
    for index in range(args.rounds):
        order = [False, True] if index % 2 == 0 else [True, False]
        pair = {}
        for latest in order:
            pair["latest" if latest else "exact"] = await run_round(args.binary, port, latest)
            port += 2
        rounds.append(pair)
        print(json.dumps(pair), flush=True)
    exact_msgs = [row["exact"]["messages"] for row in rounds]
    latest_msgs = [row["latest"]["messages"] for row in rounds]
    exact_rows = [row["exact"]["rows"] for row in rounds]
    latest_rows = [row["latest"]["rows"] for row in rounds]
    report = {
        "rounds": rounds,
        "exactMessagesMedian": statistics.median(exact_msgs),
        "latestMessagesMedian": statistics.median(latest_msgs),
        "messageReduction": 1 - (statistics.median(latest_msgs) / statistics.median(exact_msgs)),
        "exactRowsMedian": statistics.median(exact_rows),
        "latestRowsMedian": statistics.median(latest_rows),
        "rowReduction": 1 - (statistics.median(latest_rows) / statistics.median(exact_rows)),
        "latestP99AgeMs": [row["latest"]["p99AgeMs"] for row in rounds],
        "latestMaxAgeMs": [row["latest"]["maxAgeMs"] for row in rounds],
        "exactLastQty": [row["exact"]["lastQty"] for row in rounds],
        "latestLastQty": [row["latest"]["lastQty"] for row in rounds],
    }
    Path(args.out).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: report[k] for k in report if k != "rounds"}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
