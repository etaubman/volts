"""Measure desk traffic on a private loopback broker. Run in Linux with Python 3.11+."""

import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import multiprocessing
from pathlib import Path
import platform
import random
import sys
import time
from uuid import uuid4

import websockets

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients/python"))
from volts_client.testkit import VoltsTestBroker

BOOKS = 40
SYMBOLS = 125
VISIBLE = 80
EXTRA = 20
WIDTH = VISIBLE + 2 * EXTRA
WINDOWS = SYMBOLS - WIDTH + 1
CAPS = [
    "dx_extensions_v1",
    "dx_live_query_v1",
    "dx_changefeed_v1",
    "dx_read_v1",
    "dx_query_v1",
    "dx_viewport_v1",
    "dx_rank_updates_v1",
]
clock = time.perf_counter_ns


def check(ok, why):
    if not ok:
        raise AssertionError(why)


def principal(name, topics, role="reader"):
    return dict(
        id=name, roles=[role], tenant="firm", tokens=[uuid4().hex], topics=topics
    )


def key(n):
    return f"Q{n:03d}"


def datum(desk, seq, slot, sent):
    size = (128, 512, 2048)[slot % 3]
    return {
        "desk": desk,
        "seq": seq,
        "symbol": slot,
        "sent": str(sent),
        "pad": "x" * max(0, size - 82),
    }


def profile(samples):
    if not samples:
        return {}
    ordered = sorted(samples)
    return {
        "samples": len(samples),
        **{
            label: round(ordered[math.ceil(len(samples) * pct) - 1] / 1_000_000, 3)
            for label, pct in (
                ("p50Ms", 0.5),
                ("p99Ms", 0.99),
                ("p999Ms", 0.999),
                ("maxMs", 1),
            )
        },
    }


async def send(ws, command):
    body = json.dumps(command, separators=(",", ":"))
    await ws.send(body)
    return len(body)


async def frame(ws, counters, trace=None):
    while True:
        raw = await ws.recv()
        if trace is not None:
            trace.received = clock()
        counters["rxBytes"] += len(raw)
        result = json.loads(raw)
        if result["op"] != "HEARTBEAT":
            return result


@asynccontextmanager
async def connect(url, credential, counts):
    async with websockets.connect(
        url,
        open_timeout=10,
        close_timeout=1,
        compression=None,
        max_queue=32,
        ping_interval=None,
    ) as ws:
        await send(
            ws,
            {
                "op": "HELLO",
                "rid": "h",
                "versions": [1],
                "client": "desk-load",
                "token": credential,
                "capabilities": CAPS,
            },
        )
        welcome = await frame(ws, counts)
        check(welcome["op"] == "WELCOME", welcome.get("code"))
        for cap in CAPS[1:]:
            check(welcome["extensions"][cap]["version"] == 1, cap)
        yield ws


class Screen:
    def __init__(self, index, run, token):
        self.run, self.user, self.token = run, index, token
        self.desk = index % BOOKS
        self.topic = f"desk{self.desk}"
        self.tape = f"book{self.desk}"
        self.events = Counter()
        self.first = asyncio.Event()
        self.cut = None
        self.seen = 0
        self.scroll = False
        self.slow = False
        self.rejoin = False
        self.live = False
        self.revision = 0
        self.rows = {}
        self.offset = 0
        self.pending = None
        self.latency = []
        self.display = []
        self.repair = []
        self.last_paint = 0
        self.latest = {}
        self.peak = 0
        self.audit = getattr(run.args, "audit", None)
        if self.audit:
            self.audit = self.audit(index)
        self.trace = None
        if hasattr(run.args, "measure"):
            from desk_measure import Reader
            self.trace = Reader(index)

    async def read(self, lifetime):
        async with self.run.slots:
            ws = await lifetime.enter_async_context(
                connect(self.run.url, self.token, self.events)
            )
            await send(
                ws,
                {
                    "op": "GET",
                    "rid": "deny",
                    "topic": f"desk{(self.desk + 1) % BOOKS}",
                    "key": "F",
                },
            )
            denied = await frame(ws, self.events)
            check(
                denied.get("op") == "ERROR" and denied.get("code") == "NOT_ENTITLED",
                "denied probe",
            )
            self.events["denied"] += 1
            self.ws = ws
            if self.audit:
                self.audit.address = ws.local_address
            await self.open_views(ws)
            # All sockets reach their verified cuts before the producer starts.
        await self.run.launch.wait()
        if self.rejoin:
            # Keep consuming up to the planned network interruption. Sleeping
            # the socket here would unintentionally throttle every rejoining user.
            try:
                async with asyncio.timeout(self.run.delay(self)):
                    await self.drive(self.ws)
            except TimeoutError:
                pass
            self.live = False
            self.events["stale"] += 1
            t = clock()
            if self.audit:
                self.audit.record(t, None)
            await self.ws.close()
            if self.trace:
                self.trace.resume = clock()
            async with connect(self.run.url, self.token, self.events) as ws:
                self.ws = ws
                await self.open_views(ws)
                self.repair.append(clock() - t)
                if self.trace:
                    self.trace.repaired = clock()
                self.events["reconnected"] += 1
                await self.drive(ws)
        else:
            await self.drive(self.ws)

    async def open_views(self, ws):
        self.rows.clear()
        self.latest.clear()
        self.pending = None
        self.offset = 0
        self.revision = 1
        self.serial = {"market": 0, "fills": 0}
        self.epochs = {}
        subscribe = {
            "op": "SUBSCRIBE_CHANGES",
            "topic": self.topic,
            "sid": "fills",
            "rid": "risk",
            "includeAfter": True,
        }
        if self.cut:
            subscribe["after"] = self.cut
        await send(ws, subscribe)
        await send(
            ws,
            {
                "op": "SUBSCRIBE_QUERY",
                "sid": "market",
                "rid": "screen",
                "topic": self.tape,
                "plan": {"limit": WIDTH, "sort": [{"field": "/symbol", "dir": "asc"}]},
            },
        )
        async with asyncio.timeout(15):
            while not self.live or len(self.epochs) != 2:
                await self.apply(await frame(ws, self.events, self.trace))
        self.first.set()

    def authorized(self, data):
        check(data["desk"] == self.desk, "cross-desk disclosure")

    async def apply(self, msg):
        op = msg["op"]
        self.events["frames"] += 1
        if op == "ACCEPTED":
            self.epochs[msg["sid"]] = msg["epoch"]
            if msg["sid"] == "fills":
                pos = msg["sourceCut"][0]
                check(pos["topic"] == self.topic, "wrong feed topic")
                if self.cut is None:
                    self.cut = pos
                    check(pos["offset"] == "1", "unexpected initial orders")
                else:
                    check(
                        pos["generation"] == self.cut["generation"],
                        "generation changed",
                    )
            return
        if op == "ACK":
            check(
                self.pending
                and msg["rid"] == self.pending[0]
                and msg["revision"] == self.revision + 1,
                "edit reply identity",
            )
            return
        if op in ("END", "ERROR", "QUERY_RESET"):
            self.live = False
            self.events["stale"] += 1
            raise ValueError(f"stream ended {op} {msg.get('code')} {msg.get('reason')}")
        sid = msg["sid"]
        self.serial[sid] += 1
        check(
            self.epochs[sid] == msg["epoch"] and self.serial[sid] == int(msg["dseq"]),
            "delivery gap",
        )
        if sid == "fills":
            check(
                op == "CHANGE" and msg["topic"] == self.topic,
                "unexpected protected operation",
            )
            data = msg["after"]["data"]
            self.authorized(data)
            check(
                data["seq"] == self.seen + 1 and int(msg["offset"]) == self.seen + 2,
                "dropped, duplicate or reordered execution",
            )
            self.seen += 1
            if self.audit:
                self.audit.fill(data)
            self.cut = {**self.cut, "offset": msg["offset"]}
            if self.seen % 8 == 1:
                self.latency.append(clock() - int(data["sent"]))
            return
        if op == "SNAPSHOT_BEGIN":
            self.staged = {}
        elif op == "QUERY_DIFF_BEGIN":
            check(self.live and msg["fromRevision"] == self.revision, "revision gap")
            self.staged = self.rows.copy()
        elif op in ("ROWS", "UPSERT"):
            for row in msg["rows"] if op == "ROWS" else [msg]:
                doc = row["data"]
                self.authorized(doc)
                check(row["key"] == key(doc["symbol"]), "symbol mismatch")
                self.staged[row["key"]] = (doc["seq"], int(doc["sent"]))
                if self.trace:
                    self.trace.pending[row["key"]] = self.trace.received
                self.events["rows"] += 1
        elif op == "REMOVE":
            self.staged.pop(msg["key"])
        elif op in ("SNAPSHOT_END", "QUERY_DIFF_END"):
            rev = msg["queryRevision"]
            if rev != self.revision:
                check(self.pending and rev == self.revision + 1, "unknown revision")
                self.offset = self.pending[1]
                self.pending = None
            self.revision = rev
            check(len(self.staged) == msg["count"] == WIDTH, "broken window")
            check(set(self.staged) == self.run.expected[self.offset], "rank drift")
            self.rows = self.staged
            self.head = int(msg["cut"]["offset"])
            if self.trace:
                self.trace.commit(self.rows, self.head, SYMBOLS, clock())
            self.live = True
            self.peak = max(self.peak, len(self.rows))
            # Painting runs on the shared display clock, even with no new input.
        else:
            raise ValueError(f"unknown view event {op}")

    def paint(self):
        now = clock()
        check(self.live, "displayed stale data")
        self.events["paints"] += 1
        if self.trace:
            self.trace.paint(now, self.offset, self.head, self.run.visible[self.offset],
                             self.rows, self.latest)
        for ticker in self.run.visible[self.offset]:
            value = self.rows[ticker]
            if value[0] and self.latest.get(ticker) != value:
                self.display.append(now - value[1])
        self.latest = self.rows
        if self.audit:
            self.audit.record(now, self)
        self.last_paint = now

    async def drive(self, ws):
        while True:
            if self.slow:
                if getattr(self.run.args, "measure", None) == "D2":
                    await asyncio.sleep(min(1, self.run.args.seconds / 2))
                    self.slow = False
                else:
                    await asyncio.sleep(0.02)
            await self.apply(await frame(ws, self.events, self.trace))

    async def connect_and_run(self):
        async with AsyncExitStack() as lifetime:
            try:
                await self.read(lifetime)
            finally:
                self.live = False


class Workload:
    def __init__(self, args, binary):
        self.args = args
        self.binary = binary
        self.slots = asyncio.Semaphore(8)
        self.launch = asyncio.Event()
        self.receiver_stats = []
        self.expected = [
            {key(i) for i in range(skip, skip + WIDTH)} for skip in range(WINDOWS)
        ]
        self.visible = [
            [key(i) for i in range(start + EXTRA, start + EXTRA + VISIBLE)]
            for start in range(WINDOWS)
        ]
        self.stats = Counter()
        self.times = {"fills": [], "quotes": []}
        self.quote_times = []
        self.completed = {}
        self.sent = {}
        self.quote_acks = []
        self.totals = {"fills": [0] * BOOKS, "quotes": [0] * BOOKS}
        self.peak_rss = 0
        self.status = "incomplete"
        self.failures = []
        self.principals = [
            principal(
                "feed",
                [f"{name}{i}" for name in ("desk", "book") for i in range(BOOKS)],
                "writer",
            )
        ]
        self.apps = []
        for i in range(args.users):
            user = principal(f"trader{i}", [f"desk{i % BOOKS}", f"book{i % BOOKS}"])
            self.principals.append(user)
            self.apps.append(Screen(i, self, user["tokens"][0]))
        rng = random.Random(args.seed)
        for name, percent in (("scroll", 5), ("rejoin", 10), ("slow", 1)):
            for app in rng.sample(self.apps, round(args.users * percent / 100)):
                setattr(app, name, True)
        self.movers = rng.sample(self.apps, round(args.users * 0.02))
        for app in self.apps:
            if getattr(args, "measure", None) in ("D1", "D4"):
                app.slow = False
            app.impaired = app.slow

    def delay(self, app):
        if getattr(self.args, "measure", None) == "D4":
            return self.args.seconds / 2
        return 0.15 + (app.user * 31 % 100) / 100 * min(self.args.seconds * 0.75, 59)

    async def edit(self):
        tick = 0
        while clock() < self.end:
            for a in self.apps:
                if a.live and clock() - a.last_paint >= 250_000_000:
                    a.paint()
                if not a.live or a.pending:
                    continue
                moving = a.scroll and tick % 100 < 10
                change = a in self.movers and tick % 100 == 5
                if moving or change:
                    offset = (a.offset + 3) % WINDOWS if moving else a.offset
                    rid = "move" + str(tick)
                    req = {
                        "op": "MODIFY_VIEWPORT",
                        "rid": rid,
                        "subId": "market",
                        "expectedRevision": a.revision,
                        "offset": offset,
                        "limit": WIDTH,
                    }
                    if change:
                        req = {
                            "op": "MODIFY_QUERY",
                            "rid": rid,
                            "sid": "market",
                            "epoch": a.epochs["market"],
                            "expectedRevision": a.revision,
                            "plan": {
                                "limit": WIDTH,
                                "sort": [{"field": "/symbol", "dir": "asc"}],
                                "filter": {
                                    "v": 1,
                                    "op": "gte",
                                    "field": "/symbol",
                                    "value": {"type": "int", "value": "0"},
                                },
                            },
                        }
                    a.pending = rid, offset
                    await a.ws.send(json.dumps(req))
                    self.stats["plans" if change else "moves"] += 1
            tick += 1
            await asyncio.sleep(0.1)

    async def publish(self, lane, ws, count, seed=False, probe=None):
        total = self.totals[lane]
        sent_at = {}
        credit = asyncio.Semaphore(4096)
        rate = self.args.protected if lane == "fills" else self.args.market

        async def replies():
            for n in range(count):
                ack = await frame(ws, self.stats)
                check(
                    ack["op"] == "ACK"
                    and ack["rid"] == str(n)
                    and ack.get("level") == "APPLIED"
                    and ack.get("achieved") == "APPLIED",
                    f"receipt failure {ack.get('code')} {ack.get('level')} {ack.get('achieved')}",
                )
                check(
                    int(ack["offset"])
                    == n // BOOKS
                    + 1
                    + (0 if seed else SYMBOLS if lane == "quotes" else 1),
                    "receipt offset",
                )
                if not seed:
                    if lane == "quotes" and hasattr(self.args, "measure"):
                        self.quote_acks.append(clock())
                    self.stats[lane + "Ack"] += 1
                    self.times[lane].append(clock() - sent_at.pop(n))
                    credit.release()

        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(replies())
            for n in range(count):
                if not seed and n % max(1, min(32, rate // 500)) == 0:
                    wait = (self.start + n * 10**9 // rate - clock()) / 1e9
                    await asyncio.sleep(max(0, wait))
                    if probe:
                        probe.wake(n, self.start + n * 10**9 // rate, rate)
                desk = n % BOOKS
                seq = n // BOOKS + 1
                slot = (seq - 1) % SYMBOLS
                topic = ("desk" if lane == "fills" else "book") + str(desk)
                if not seed:
                    if credit.locked():
                        self.stats[lane + "Backpressure"] += 1
                        if probe:
                            probe.blocked(n)
                    await credit.acquire()
                    if probe:
                        probe.acquired()
                data = datum(desk, 0 if seed else seq, slot, clock())
                if not seed and lane == "fills":
                    data["state"] = ("FILLED", "WORKING", "CANCELLED")[seq % 3]
                if not seed:
                    sent_at[n] = clock()
                    if lane == "quotes" and getattr(self.args, "audit", None):
                        self.quote_times.append(sent_at[n])
                self.stats["txBytes"] += await send(
                    ws,
                    {
                        "op": "PUBLISH",
                        "rid": str(n),
                        "topic": topic,
                        "key": "F" if lane == "fills" else key(slot),
                        "data": data,
                    },
                )
                if not seed:
                    self.stats[lane + "Sent"] += 1
                    total[desk] = seq
            if not seed:
                self.sent[lane] = clock()
                elapsed = max(clock() - self.start, self.args.seconds * 10**9)
                if hasattr(self.args, "measure"):
                    self.stats[lane + "ElapsedNs"] = elapsed
                    self.stats[lane + "Ingress"] = count * 10**9 / elapsed
                else:
                    self.stats[lane + "Ingress"] = round(count / (elapsed / 1e9))
        if not seed:
            self.completed[lane] = clock()

    def current(self, a):
        if not a.live or a.pending or a.seen != self.totals["fills"][a.desk]:
            return False
        n = self.totals["quotes"][a.desk]
        for j in range(a.offset, a.offset + WIDTH):
            version = n - ((n - 1 - j) % SYMBOLS)
            if a.rows[key(j)][0] != max(0, version):
                return False
        return True

    async def resources(self, pid):
        while True:
            stat = Path(f"/proc/{pid}/status").read_text()
            rss = int(stat.split("VmRSS:")[1].split()[0])
            self.peak_rss = max(self.peak_rss, rss)
            check(rss <= self.args.max_mib * 1024, "broker resident budget exceeded")
            await asyncio.sleep(0.25)

    async def readers(self, pipe):
        async with asyncio.TaskGroup() as group:
            for app in self.apps:
                group.create_task(app.connect_and_run())
            async with asyncio.timeout(90):
                await asyncio.gather(*(app.first.wait() for app in self.apps))
            for app in self.apps:
                if app.audit:
                    app.audit.record(clock(), app)
            pipe.send("ready")
            self.start = await asyncio.to_thread(pipe.recv)
            self.end = self.start + self.args.seconds * 10**9
            await asyncio.sleep(max(0, (self.start - clock()) / 1e9))
            self.launch.set()
            group.create_task(self.edit())
            self.totals = await asyncio.to_thread(pipe.recv)
            async with asyncio.timeout(30):
                if hasattr(self.args, "measure"):
                    remaining = set(self.apps)
                    while remaining:
                        for a in list(remaining):
                            if clock() >= self.end and self.current(a):
                                a.trace.drained = clock()
                                remaining.remove(a)
                        if remaining:
                            await asyncio.sleep(0.05)
                else:
                    while clock() < self.end or not all(self.current(a) for a in self.apps):
                        await asyncio.sleep(0.05)
                for a in self.apps:
                    a.paint()
                self.drained = clock()
                self.matched = len(self.apps)
                raise Done()

    async def run(self):
        ctx = multiprocessing.get_context("spawn")
        peers = []
        self.matched = 0
        async with asyncio.TaskGroup() as group:
            try:
                group.create_task(self.resources(self.broker._child.pid))
                async with connect(
                    self.url, self.principals[0]["tokens"][0], self.stats
                ) as md:
                    await self.publish("fills", md, BOOKS, seed=True)
                    await self.publish("quotes", md, BOOKS * SYMBOLS, seed=True)
                for i in range(self.args.drivers):
                    inbox, child = ctx.Pipe()
                    worker = ctx.Process(
                        target=reader_main,
                        args=(
                            self.args,
                            self.binary,
                            self.url,
                            self.principals[1 + i :: self.args.drivers],
                            i,
                            child,
                        ),
                    )
                    worker.start()
                    child.close()
                    peers.append((worker, inbox))
                async with asyncio.timeout(110):
                    for _, pipe in peers:
                        result = await asyncio.to_thread(pipe.recv)
                        check(result == "ready", str(result))
                self.stats["initialized"] = self.args.users
                async with (
                    connect(
                        self.url, self.principals[0]["tokens"][0], self.stats
                    ) as md,
                    connect(
                        self.url, self.principals[0]["tokens"][0], self.stats
                    ) as critical,
                ):
                    self.start = clock() + 500_000_000
                    self.end = self.start + self.args.seconds * 10**9
                    for _, pipe in peers:
                        pipe.send(self.start)
                    try:
                        async with asyncio.timeout(self.args.seconds + 20):
                            await asyncio.gather(
                                self.publish(
                                    "quotes", md, self.args.market * self.args.seconds
                                ),
                                self.publish(
                                    "fills",
                                    critical,
                                    self.args.protected * self.args.seconds,
                                ),
                            )
                    finally:
                        for _, pipe in peers:
                            try:
                                pipe.send(self.totals)
                            except (BrokenPipeError, EOFError):
                                pass
                    async with asyncio.timeout(50):
                        for _, pipe in peers:
                            part = await asyncio.to_thread(pipe.recv)
                            self.receiver_stats.append(part)
                            self.failures.extend(part.get("errors", [])[:2])
                            self.stats.update(part.get("events", {}))
                            self.matched += part.get("verified", 0)
                        self.status = (
                            "reconciled"
                            if self.matched == self.args.users
                            else "incomplete"
                        )
                        raise Done()
            finally:
                for proc, pipe in peers:
                    pipe.close()
                    if proc.is_alive():
                        proc.terminate()
                for proc, _ in peers:
                    proc.join(timeout=3)
                    if proc.is_alive():
                        proc.kill()
                        proc.join(timeout=3)

    def output(self):
        counts = self.stats.copy()
        failures = list(self.failures)
        for lane, rate in (
            ("quotes", self.args.market),
            ("fills", self.args.protected),
        ):
            if (
                counts[lane + "Ack"] != rate * self.args.seconds
                or counts[lane + "Ingress"] < 0.95 * rate
            ):
                failures.append(lane + " rate or receipt gate")
        expected = sum(self.totals["fills"][a.desk] for a in self.apps)
        actual = sum(d["observed"] for d in self.receiver_stats)
        if (
            self.status != "reconciled"
            or actual != expected
            or counts["reconnected"] != round(0.1 * self.args.users)
        ):
            failures.append("incomplete recovery or final image")

        def latency(name):
            return profile([v for driver in self.receiver_stats for v in driver[name]])

        display = latency("display")
        protected = latency("latency")
        if (
            counts["denied"] != self.args.users
            or counts["stale"] != counts["reconnected"]
        ):
            failures.append("access and freshness state transitions")
        if counts["moves"] < round(0.05 * self.args.users) or counts["plans"] < len(
            self.movers
        ):
            failures.append("incomplete viewport or filter burst")
        if not hasattr(self.args, "measure") and (not display or display["p99Ms"] > 500):
            failures.append("display freshness")
        if counts["frames"]:
            counts["peakViewRows"] = max(d["peak"] for d in self.receiver_stats)
            if counts["peakViewRows"] != WIDTH:
                failures.append("viewport retention budget")
        report = {
            "utc": datetime.now(timezone.utc).isoformat(),
            "os": platform.platform(),
            "brokerSha256": hashlib.sha256(self.binary.read_bytes()).hexdigest(),
            "universe": {
                "symbols": BOOKS * SYMBOLS,
                "books": BOOKS,
                "visible": VISIBLE,
                "overscanPerSide": EXTRA,
            },
            "configuration": vars(self.args),
            "socketsReady": counts["initialized"],
            "verifiedAtDrain": self.matched,
            "mixedCounts": counts,
            "peakBrokerKiB": self.peak_rss,
            "expectedCritical": expected,
            "observedCritical": actual,
            "status": self.status,
            "sampledCritical": protected,
            "display": display,
            "reconnect": latency("repair"),
            "receipt": {lane: profile(v) for lane, v in self.times.items()},
            "failures": failures,
            "result": "failed" if failures else "screen-only",
        }
        if hasattr(self.args, "measure") and hasattr(self, "start"):
            from desk_measure import summarize
            report["measurement"] = summarize(
                self, BOOKS, SYMBOLS, EXTRA, VISIBLE
            )
            changed = report["measurement"]["changed"]
            if not changed["samples"] or changed["p99Ns"] > 500_000_000:
                failures.append("display freshness")
                report["result"] = "failed"
        return report


def errors(problem):
    if isinstance(problem, BaseExceptionGroup):
        for child in problem.exceptions:
            yield from errors(child)
    else:
        yield f"{type(problem).__name__}: {problem}"[:160]


def reader_main(args, binary, url, credentials, shard, pipe):
    # Worker sockets share a monotonic clock with publishers on this host.
    load = Workload(args, binary)
    load.url = url
    load.apps = load.apps[shard :: args.drivers]
    for app, credential in zip(load.apps, credentials, strict=True):
        app.token = credential["tokens"][0]
    load.movers = [a for a in load.movers if a in load.apps]
    load.matched = 0
    try:
        asyncio.run(load.readers(pipe))
    except* Done:
        pass
    except* Exception as exc:
        load.failures.extend(list(errors(exc))[:3])
    finally:
        counts = load.stats.copy()
        for app in load.apps:
            counts.update(app.events)
        answer = dict(
            peak=max(a.peak for a in load.apps),
            observed=sum(a.seen for a in load.apps),
            verified=load.matched,
            events=counts,
            errors=load.failures,
        )
        for name in ("display", "latency", "repair"):
            answer[name] = [v for a in load.apps for v in getattr(a, name)]
        if getattr(args, "audit", None):
            answer["drained"] = getattr(load, "drained", None)
            answer["users"] = [a.audit.finish(a) for a in load.apps]
        if hasattr(args, "measure"):
            answer["readers"] = [
                a.trace.record(a.impaired, a.rejoin) for a in load.apps
            ]
        pipe.send(answer)
        pipe.close()


class Done(Exception):
    """Normal teardown after every view reached its independent oracle."""


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--users", type=int, choices=[50, 100, 250, 500, 750], default=50
    )
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument(
        "--drivers", type=int, choices=range(1, 17), default=5, metavar="1..16"
    )
    parser.add_argument("--seed", type=int, default=5031)
    parser.add_argument("--protected", type=int, default=20000)
    parser.add_argument("--market", type=int, default=50000)
    parser.add_argument("--max-mib", type=int, default=3072)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--measure", choices=["D1", "D2", "D3", "D4"],
                        default=argparse.SUPPRESS, help="Record diagnostics for this scenario")
    args = parser.parse_args()
    if (
        not 1 <= args.seconds <= 300
        or not 1 <= args.protected <= 20000
        or not 1 <= args.market <= 50000
    ):
        parser.error("Use 1-300 seconds and positive rates within the desk envelope")
    local = Path(args.binary).resolve(strict=True)
    workload = Workload(args, local)
    workload.matched = 0
    try:
        with VoltsTestBroker(
            local, principals=workload.principals, timeout=30
        ) as broker:
            workload.broker = broker
            workload.url = broker.endpoint
            try:
                asyncio.run(workload.run())
            except* Done:
                pass
            except* Exception as problem:
                workload.failures.extend(list(errors(problem))[:5])
    finally:
        report = workload.output()
        print(json.dumps(report, default=str, indent=2))
    return int(report["result"] == "failed")


if __name__ == "__main__":
    raise SystemExit(run())
