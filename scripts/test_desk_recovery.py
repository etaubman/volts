"""Q03 nightly live desk controls. Linux, Python 3.11 and websockets 16."""
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import json
import os
from pathlib import Path
import shlex
import socket
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import websockets

from dx_desk_load import (BOOKS, CAPS, SYMBOLS, WIDTH, ROOT, VoltsTestBroker, Workload, clock, datum,
                          frame, key, send)


def plan(start):
    spec = {"limit": WIDTH, "sort": [{"field": "/symbol", "dir": "asc"}]}
    if start:
        spec["filter"] = {"v": 1, "op": "gte", "field": "/symbol",
                          "value": {"type": "int", "value": str(start)}}
    return spec


class View:
    def __init__(self, desk, index):
        self.run = desk
        self.index = index
        self.book = index % BOOKS
        self.topic = f"book{self.book}"
        self.counts = Counter()

    async def open(self, stack):
        self.ws = await stack.enter_async_context(websockets.connect(
            self.run.url, compression=None, ping_interval=None, close_timeout=2))
        await send(self.ws, dict(op="HELLO", rid="h", versions=[1], client=f"seat{self.index}",
                                 token=self.run.principals[self.index + 1]["tokens"][0],
                                 capabilities=[*CAPS, "dx_query_reset_v1"]))
        hello = await self.receive("WELCOME")
        for cap in [*CAPS[1:], "dx_query_reset_v1"]:
            if hello["extensions"][cap]["version"] != 1:
                raise AssertionError(cap)

    async def receive(self, op):
        msg = await frame(self.ws, self.counts)
        if msg["op"] != op:
            raise AssertionError((op, str(msg)[:320]))
        return msg

    def sequence(self, msg, revision):
        self.serial += 1
        actual = msg["sid"], msg["epoch"], int(msg["dseq"]), msg["queryRevision"]
        expected = "market", self.epoch, self.serial, revision
        if actual != expected:
            raise AssertionError((actual, expected))

    async def snapshot(self, start=0, checkpoint=None, head=SYMBOLS):
        req = dict(op="SUBSCRIBE_QUERY", sid="market", rid="open", topic=self.topic, plan=plan(start))
        if checkpoint:
            req.update(start="after", checkpoint=checkpoint)
        await send(self.ws, req)
        info = await self.receive("ACCEPTED")
        if checkpoint and info["recovery"]["mode"] != "snapshot":
            raise AssertionError(info)
        self.epoch = info["epoch"]
        self.serial = 0
        self.revision = 1
        begin = await self.receive("SNAPSHOT_BEGIN")
        self.sequence(begin, 1)
        rows = {}
        for rank in range(WIDTH):
            msg = await self.receive("ROWS")
            self.sequence(msg, 1)
            row, = msg["rows"]
            rows[row["key"]] = (rank, row["data"])
        end = await self.receive("SNAPSHOT_END")
        self.sequence(end, 1)
        if begin["cut"] != end["cut"] or [end["cut"]] != info["sourceCut"]:
            raise AssertionError("snapshot cut changed")
        self.install(rows, end, start, head)

    def install(self, rows, end, start, head):
        expected = {key(i): (i-start, self.book, i, head-SYMBOLS if i == 50 else 0)
                    for i in range(start, start + WIDTH)}
        observed = {k: (rank, data["desk"], data["symbol"], data["seq"])
                    for k, (rank, data) in rows.items()}
        if (observed != expected or end["count"] != WIDTH or
                end["cut"]["topic"] != self.topic or int(end["cut"]["offset"]) != head):
            raise AssertionError((end, list(set(expected.items()) ^ set(observed.items()))[:6]))
        self.rows, self.cut = rows, end["cut"]

    async def diff(self, start, head, edit=None):
        revision = self.revision
        if edit:
            ack = await self.receive("ACK")
            revision += 1
            if (ack["rid"], ack["revision"], ack["epoch"]) != (edit, revision, self.epoch):
                raise AssertionError(ack)
        begin = await self.receive("QUERY_DIFF_BEGIN")
        self.sequence(begin, revision)
        if (begin["fromRevision"], begin["toRevision"]) != (self.revision, revision):
            raise AssertionError(begin)
        staged = self.rows.copy()
        while True:
            msg = await frame(self.ws, self.counts)
            self.sequence(msg, revision)
            if msg["op"] == "REMOVE":
                del staged[msg["key"]]
            elif msg["op"] == "UPSERT":
                staged[msg["key"]] = (msg["rank"], msg["data"])
            elif msg["op"] == "QUERY_DIFF_END":
                if begin["cut"] != msg["cut"]:
                    raise AssertionError("mixed cuts")
                for k, rank in msg.get("moves", []):
                    staged[k] = (rank, staged[k][1])
                self.install(staged, msg, start, head)
                self.revision = revision
                return
            else:
                raise AssertionError(msg)


class Desk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runner = asyncio.Runner()
        cls.addClassCleanup(cls.runner.close)
        cls.stack = AsyncExitStack()
        folder = TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        binary = Path(os.environ.get("Q03_BINARY", ROOT / "target/debug/volts-broker")).resolve(strict=True)
        # Scope reduced history to this child. The testkit strips inherited broker overrides.
        launcher = Path(folder.name) / "retention"
        launcher.write_text('#!/bin/sh\nexport VOLTS_VOLATILE_RETENTION_ENTRIES=128\nexec ' +
                            shlex.quote(str(binary)) + ' "$@"\n')
        launcher.chmod(0o700)
        cls.work = Workload(SimpleNamespace(users=100, seed=5031, protected=1, market=1), binary)
        cls.child = VoltsTestBroker(launcher, principals=cls.work.principals)
        cls.child.__enter__()
        cls.addClassCleanup(cls.child.close)
        cls.addClassCleanup(cls.runner.run, cls.stack.aclose())
        cls.work.url = cls.child.endpoint
        cls.views = [View(cls.work, i) for i in range(100)]
        cls.runner.run(cls.start())

    @classmethod
    async def start(cls):
        from dx_desk_load import connect
        async with asyncio.timeout(120):
            cls.writer = await cls.stack.enter_async_context(
                connect(cls.work.url, cls.work.principals[0]["tokens"][0], cls.work.stats))
            await cls.work.publish("quotes", cls.writer, BOOKS * SYMBOLS, seed=True)
            async def prepare(view):
                await view.open(cls.stack)
                await view.snapshot()
            for i in range(0, 100, 10):
                await asyncio.gather(*(prepare(view) for view in cls.views[i:i+10]))
            if len({v.ws.local_address for v in cls.views}) != 100:
                raise AssertionError("expected 100 independent authenticated readers")

    def exercise(self, operation):
        async def bounded():
            async with asyncio.timeout(60):
                await operation()
        self.runner.run(bounded())

    def test_q03_07_scroll(self):
        async def move(view):
            for revision, offset in [(1, 2), (2, 5)]:
                await send(view.ws, dict(op="MODIFY_VIEWPORT", rid=f"r{revision}", subId="market",
                                         expectedRevision=revision, offset=offset, limit=WIDTH))
            # The two edits have both been sent before reading either ACK.
            await view.diff(2, SYMBOLS, "r1")
            await view.diff(5, SYMBOLS, "r2")
            self.assertEqual(view.revision, 3)

        async def run():
            await asyncio.gather(*(move(v) for v in self.views[:5]))
        self.exercise(run)

    def test_q03_08_filter_reconnect_overlap(self):
        async def change(view):
            edit = view.index in (10, 20)
            if edit:
                await send(view.ws, dict(op="MODIFY_QUERY", rid="edit", sid="market",
                                         epoch=view.epoch, expectedRevision=1, plan=plan(4)))
            if view.index == 20:
                await view.diff(4, SYMBOLS, "edit")
            else:
                # One user reconnects with a filter edit still outstanding.
                prior = view.cut
                await view.ws.close()
                replacement = View(self.work, view.index)
                await replacement.open(self.stack)
                await replacement.snapshot(4 if edit else 0, prior)
                self.views[view.index] = replacement

        async def run():
            await asyncio.gather(*(change(v) for v in self.views[10:21]))
        self.exercise(run)

    async def update(self, view, seq):
        await send(self.writer, dict(op="PUBLISH", rid=str(seq), topic=view.topic,
                                     key=key(50), data=datum(view.book, seq, 50, clock())))
        reply = await frame(self.writer, self.work.stats)
        self.assertEqual((reply["op"], reply["rid"], reply["level"], int(reply["offset"])),
                         ("ACK", str(seq), "APPLIED", SYMBOLS+seq))

    def test_q03_09_repair_after_backlog(self):
        async def run():
            slow, healthy = self.views[30], self.views[70]
            transport = slow.ws.transport
            probe = transport.get_extra_info("socket").dup()
            probe.setblocking(False)
            backlog, healthy_ns = [], []
            transport.pause_reading()
            try:
                for seq in range(1, 31):
                    before = clock()
                    await self.update(slow, seq)
                    await healthy.diff(0, SYMBOLS+seq)
                    healthy_ns.append(clock()-before)
                    if seq % 10 == 0:
                        # Peer delivery and slow-socket enqueue are concurrent.
                        # Require a growing kernel queue before publishing more.
                        prior = backlog[-1] if backlog else 0
                        async with asyncio.timeout(10):
                            while True:
                                try:
                                    held = len(probe.recv(1 << 20, socket.MSG_PEEK))
                                    if held > prior:
                                        backlog.append(held)
                                        break
                                except BlockingIOError:
                                    pass
                                await asyncio.sleep(0.001)
                self.assertTrue(0 < backlog[0] < backlog[1] < backlog[2], backlog)
            finally:
                probe.close()
                resume = clock()
                transport.resume_reading()
            for seq in range(1, 31):
                await slow.diff(0, SYMBOLS+seq)
            self.assertEqual(slow.rows, healthy.rows)
            print(json.dumps(dict(backlogBytes=backlog, repairNs=clock()-resume, healthyNs=healthy_ns)))
        self.exercise(run)

    def test_q03_10_expired_history(self):
        async def run():
            view = self.views[39]
            prior = view.cut
            await view.ws.close()
            for seq in range(1, 132):
                await self.update(view, seq)
            recovery = View(self.work, 39)
            await recovery.open(self.stack)
            await send(recovery.ws, dict(op="SUBSCRIBE_CHANGES", rid="history", sid="replay",
                                         topic=view.topic, after=prior, includeAfter=True))
            error = await recovery.receive("ERROR")
            self.assertEqual(error["code"], "HISTORY_UNAVAILABLE")
            await recovery.snapshot(checkpoint=prior, head=SYMBOLS+131)
            print("history unavailable, stale until verified full snapshot", recovery.cut)
        self.exercise(run)


if __name__ == "__main__":
    unittest.main()
