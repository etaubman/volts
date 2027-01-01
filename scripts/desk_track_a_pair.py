"""Open-loop Track A pairs. Requires Python 3.11+, websockets and psutil."""
import argparse
import asyncio
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections import Counter
from contextlib import AsyncExitStack

import psutil
import websockets

clock = time.perf_counter
CAP = "dx_multi_topic_publish_v1"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def receive(ws):
    while True:
        msg = json.loads(await ws.recv())
        if msg["op"] != "HEARTBEAT":
            return msg


async def connect(stack, port, enabled, strict):
    for _ in range(200):
        try:
            ws = await stack.enter_async_context(websockets.connect(
                f"ws://127.0.0.1:{port}/v1/ws", compression=None, max_queue=1024,
                close_timeout=1, open_timeout=2))
            break
        except OSError:
            await asyncio.sleep(.025)
    else:
        raise TimeoutError("broker did not start")
    caps = ["dx_extensions_v1"] + ([CAP] if enabled else []) + (["strict_receipt"] if strict else [])
    await ws.send(json.dumps(dict(op="HELLO", versions=[1], rid="h", capabilities=caps)))
    welcome = await receive(ws)
    if welcome["op"] != "WELCOME" or (welcome.get("extensions", {}).get(CAP, {}).get("version") == 1) != enabled:
        raise ValueError(welcome)
    return ws


def validate(msg, lane, n, heads, levels):
    if (msg.get("rid") != f"{lane}-{n}" or msg.get("op") != "ACK"
            or msg.get("level") != "APPLIED" or msg.get("duplicate")):
        raise ValueError((lane, n, msg))
    topic = n % 40
    offset = int(msg["offset"])
    if offset <= heads[topic]:
        raise ValueError(("non-monotonic offset", lane, n, msg))
    heads[topic] = offset
    levels[msg["achieved"]] += 1
    return topic, offset


async def drive(sockets, enabled, args, proc):
    # Fixed-size bursts scheduled from one absolute origin, independent of ACKs.
    # Warm up all owners and check offsets across both producers, including warmup.
    count = args.rate * args.seconds // len(sockets)
    burst = args.burst
    warm = 80
    seen = [set() for _ in range(40)]
    heads = [Counter() for _ in sockets]
    suffix = ',"independentTopics":true' if enabled else ''
    if args.mode == "strict":
        suffix += ',"receipt":"DURABLE"'

    async def send(lane, n):
        await sockets[lane].send(
            f'{{"op":"PUBLISH","rid":"{lane}-{n}","topic":"t{n % 40}",'
            f'"key":"k{lane}","data":{{"qty":{n},"lane":{lane}}}{suffix}}}')

    async def read(lane, n, levels):
        topic, offset = validate(await receive(sockets[lane]), lane, n, heads[lane], levels)
        if offset in seen[topic]:
            raise ValueError(("duplicate offset", topic, offset))
        seen[topic].add(offset)

    for lane in range(len(sockets)):
        for n in range(warm):
            await send(lane, n)
        for n in range(warm):
            await read(lane, n, Counter())
    await asyncio.sleep(.1)
    process = psutil.Process(proc.pid)

    def cpu():
        t = process.cpu_times()
        return t.system + t.user

    def due(i):
        return start + (i // burst * burst) * len(sockets) / args.rate

    async def wait_until(deadline):
        # Keep draining replies during long gaps without spinning a core.
        while (remaining := deadline - clock()) > 0:
            await asyncio.sleep(max(0, remaining - .002))

    async def reader(lane):
        levels = Counter()
        samples = []
        in_window = 0
        for i in range(count):
            await read(lane, warm + i, levels)
            now = clock()
            in_window += now <= stop
            samples.append((now - due(i)) * 1000)
        return dict(acks=len(samples), in_window=in_window, levels=levels,
                    p99_ms=sorted(samples)[math.ceil(.99 * len(samples)) - 1],
                    last_ack_s=now-start)

    before = cpu()
    start = clock()
    stop = start + args.seconds
    sent = [0] * len(sockets)
    async with asyncio.TaskGroup() as group:
        readers = [group.create_task(reader(lane)) for lane in range(len(sockets))]
        for first in range(0, count, burst):
            await wait_until(due(first))
            for lane in range(len(sockets)):
                for i in range(first, min(first + burst, count)):
                    await send(lane, warm + i)
                    sent[lane] += clock() <= stop
            await asyncio.sleep(0)
        await wait_until(stop)
    elapsed = clock() - start
    used = cpu() - before
    lanes = [dict(task.result(), sent_in_window=s) for task, s in zip(readers, sent)]
    if any(max(offsets) != len(offsets) for offsets in seen):
        raise ValueError("non-contiguous topic ledger")
    return dict(acks=sum(l["acks"] for l in lanes), elapsed_s=elapsed,
                offered_per_s=args.rate, cpu_s=used, lanes=lanes,
                p99_ms=max(l["p99_ms"] for l in lanes), warmup=warm * len(sockets),
                rss_bytes=process.memory_info().rss)


async def arm(args, enabled):
    port, admin = free_port(), free_port()
    while port == admin:
        admin = free_port()
    with tempfile.TemporaryDirectory() as tmp:
        cmd = [str(args.binary.resolve()), "--ws-bind", f"127.0.0.1:{port}",
               "--admin-bind", f"127.0.0.1:{admin}"]
        if enabled:
            cmd.append("--multi-topic-publish")
        if args.mode != "volatile":
            cmd += ["--data-dir", tmp]
        with tempfile.TemporaryFile() as log:
            env = os.environ.copy()
            if args.broker_cpus:
                env["TOKIO_WORKER_THREADS"] = str(len(args.broker_cpus))
            proc = subprocess.Popen(cmd, stdout=log, stderr=log, env=env)
            try:
                if args.broker_cpus:
                    broker = psutil.Process(proc.pid)
                    broker.cpu_affinity(args.broker_cpus)
                    if sorted(broker.cpu_affinity()) != sorted(args.broker_cpus):
                        raise RuntimeError("broker affinity mismatch")
                async with asyncio.timeout(args.seconds + 30), AsyncExitStack() as stack:
                    sockets = [await connect(stack, port, enabled, args.mode == "strict")
                               for _ in range(args.publishers)]
                    result = await drive(sockets, enabled, args, proc)
                    with urllib.request.urlopen(f"http://127.0.0.1:{admin}/admin/v1/diagnostics", timeout=5) as r:
                        stats = json.load(r)
                    return dict(enabled=enabled, **result, gather=stats["deskPerformance"]["publishGather"])
            except Exception as exc:
                log.seek(0)
                return dict(enabled=enabled, acks=0, error=repr(exc), log=log.read()[-600:].decode(errors="replace"))
            finally:
                if proc.poll() is None:
                    proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    # Only the disposable child, after measurement and diagnostics.
                    proc.kill()
                    proc.wait()
                    print("broker teardown exceeded 10s, reaped child", file=sys.stderr)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--mode", choices=["volatile", "journal", "strict"], required=True)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--noise", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--rate", type=int, required=True, help="aggregate writes/s")
    parser.add_argument("--burst", type=int, default=128)
    parser.add_argument("--publishers", type=int, default=2)
    parser.add_argument("--broker-cpus", type=int, nargs="+", help="logical CPUs for both broker arms")
    parser.add_argument("--driver-cpu", type=int, help="separate logical CPU for the generator")
    args = parser.parse_args()
    if args.broker_cpus:
        if len(set(args.broker_cpus)) != len(args.broker_cpus) or args.driver_cpu in args.broker_cpus:
            parser.error("CPU assignments must be distinct")
    if args.driver_cpu is not None:
        psutil.Process().cpu_affinity([args.driver_cpu])
    if (min(args.rounds, args.noise, args.seconds, args.rate, args.burst, args.publishers) < 1
            or args.rate * args.seconds % args.publishers):
        parser.error("positive dimensions and equal integral per-publisher work required")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    if args.out.exists():
        parser.error("use a new output path to retain prior rounds")
    doc = dict(format="track-a-paced-v1", command=sys.orig_argv, host=platform.platform(),
               cpu=platform.processor(), cpus=os.cpu_count(), python=platform.python_version(),
               websockets=websockets.__version__, psutil=psutil.__version__,
               revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
               binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
               broker_cpus=args.broker_cpus, driver_cpu=args.driver_cpu,
               mode=args.mode, seconds=args.seconds, rate=args.rate, burst=args.burst,
               publishers=args.publishers, rounds=args.rounds, noise=[], pairs=[])
    for phase, rounds in [("noise", args.noise), ("pairs", args.rounds)]:
        for i in range(rounds):
            order = ["control", "candidate"][::(-1 if i % 2 else 1)]
            row = dict(order=order)
            doc[phase].append(row)
            for name in order:
                row[name] = await arm(args, phase == "pairs" and name == "candidate")
                args.out.write_bytes((json.dumps(doc, indent=2) + "\n").encode())
                print(phase, i, name, json.dumps(row[name]), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
