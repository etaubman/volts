"""Q03-06 Linux cost attribution. Every point starts a private, seeded broker."""

import argparse
import asyncio
from contextlib import AsyncExitStack
import json
import multiprocessing
import os
from pathlib import Path
import time

from dx_desk_load import (
    BOOKS, SYMBOLS, VoltsTestBroker, Workload, check, clock, connect, profile,
)


class Probe:
    def __init__(self):
        self.wakes = []
        self.drift = []
        self.waits = []
        self.begin = None
        self.debt = 0
        self.first = {}

    def wake(self, index, deadline, rate):
        now = clock()
        lag = max(0, now - deadline)
        self.wakes.append(lag)
        debt = lag * rate // 10**9
        self.debt = max(self.debt, debt)
        if debt >= max(1, min(32, rate // 500)):
            self.first.setdefault("lateBatch", index)

    def blocked(self, index):
        self.first.setdefault("credit", index)
        self.begin = clock()

    def acquired(self):
        if self.begin is not None:
            self.waits.append(clock() - self.begin)
            self.begin = None

    def report(self):
        first = min(self.first, key=self.first.get, default="none")
        return dict(wakeLag=profile(self.wakes), creditWait=profile(self.waits),
                    totalCreditNs=sum(self.waits), maxDebt=self.debt,
                    firstAtMessage=self.first, firstPressure=first,
                    eventLoopDrift=profile(self.drift))

    async def monitor(self, start):
        tick = start
        while True:
            await asyncio.sleep(max(0, tick - clock()) / 1e9)
            self.drift.append(max(0, clock() - tick))
            tick += 10_000_000


def publisher(args, lane, url, token, pipe):
    async def run():
        load = Workload(args, None)
        probe = Probe()
        rate = args.protected if lane == "fills" else args.market
        async with connect(url, token, load.stats) as ws:
            pipe.send("ready")
            load.start = pipe.recv()
            before = time.process_time_ns()
            monitor = asyncio.create_task(probe.monitor(load.start))
            try:
                await load.publish(lane, ws, args.seconds * rate, probe=probe)
            finally:
                monitor.cancel()
                await asyncio.gather(monitor, return_exceptions=True)
            pipe.send(dict(pid=os.getpid(), events=load.stats, **probe.report(),
                           cpuNs=time.process_time_ns() - before,
                           ack=profile(load.times[lane]), totals=load.totals[lane]))

    with pipe:
        asyncio.run(run())


def broker_cpu(pid):
    # Fields 14 and 15 after removing pid and parenthesized comm.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return sum(map(int, fields[11:13])) * 10**9 // os.sysconf("SC_CLK_TCK")


async def receive(pipe):
    while not pipe.poll():
        await asyncio.sleep(0.01)
    return pipe.recv()


async def point(args, load, mode, pid):
    ctx = multiprocessing.get_context("spawn")
    feed = load.principals[0]["tokens"][0]
    workers = {}
    async with connect(load.url, feed, load.stats) as ws:
        await load.publish("fills", ws, BOOKS, seed=True)
        await load.publish("quotes", ws, BOOKS * SYMBOLS, seed=True)
    try:
        for lane in ("fills", "quotes"):
            if mode not in (lane, "both", "publish_only"):
                continue
            inbox, out = ctx.Pipe()
            worker = ctx.Process(target=publisher, args=(args, lane, load.url, feed, out))
            worker.start()
            out.close()
            workers[lane] = worker, inbox
        async with AsyncExitStack() as stack:
            readers = []
            for app in load.apps:
                ws = await stack.enter_async_context(connect(load.url, app.token, app.events))
                if mode != "publish_only":
                    app.slow = False
                    await app.open_views(ws)
                    readers.append(asyncio.create_task(app.drive(ws)))
            try:
                for _, pipe in workers.values():
                    check(await receive(pipe) == "ready", "publisher readiness")
                load.start = clock() + 250_000_000
                for _, pipe in workers.values():
                    pipe.send(load.start)
                before = broker_cpu(pid)
                end = load.start + args.seconds * 10**9
                results = {}
                async with asyncio.timeout_at(asyncio.get_running_loop().time()
                                              + (end - clock()) / 1e9 + 30):
                    for lane, (_, pipe) in workers.items():
                        result = await receive(pipe)
                        results[lane] = result
                        count = args.seconds * (args.protected if lane == "fills" else args.market)
                        check(result["events"][lane + "Ack"] == count, "missing receipts")
                        expected = [(count + BOOKS - 1 - i) // BOOKS for i in range(BOOKS)]
                        check(result["totals"] == expected, "wrong book totals")
                        load.totals[lane] = expected
                    while clock() < end or (readers and not all(map(load.current, load.apps))):
                        for task in readers:
                            if task.done():
                                task.result()
                        await asyncio.sleep(0.01)
                for task in readers:
                    if task.done():
                        task.result()
                count = sum(r["events"][k + "Ack"] for k, r in results.items())
                check(len({r["pid"] for r in results.values()}) == len(workers),
                      "publisher process shared")
                return dict(mode=mode, users=args.users, subscribed=len(readers),
                            lanes=results, brokerCpuNsPerReceipt=(broker_cpu(pid)-before)/count,
                            drainMs=(clock()-end)/1e6)
            finally:
                for task in readers:
                    task.cancel()
                await asyncio.gather(*readers, return_exceptions=True)
    finally:
        for worker, pipe in workers.values():
            pipe.close()
            worker.join(2)
            if worker.is_alive():
                worker.kill()
                worker.join(2)


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--matrix", action="store_true")
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.seed = 5031
    args.protected, args.market, args.seconds = (20000, 50000, 30) if args.matrix else (400, 1000, 2)
    failed = False
    for args.users in ([100, 500] if args.matrix else [100]):
        for iteration in range(3 if args.matrix else 1):
            for mode in ("publish_only", "fills", "quotes", "both"):
                record = dict(case="Q03-06", iteration=iteration, mode=mode, users=args.users,
                              capacity="unrated", seconds=args.seconds, protected=args.protected,
                              market=args.market)
                try:
                    load = Workload(args, args.binary)
                    with VoltsTestBroker(args.binary, principals=load.principals, timeout=30) as broker:
                        load.url = broker.endpoint
                        record.update(asyncio.run(asyncio.wait_for(
                            point(args, load, mode, broker._child.pid), 180)))
                    record["result"] = "measured"
                except Exception as exc:
                    failed = True
                    record.update(result="failed", error=repr(exc))
                print(json.dumps(record), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(run())
