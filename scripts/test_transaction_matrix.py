"""Q11 nightly journal transition, public cut and startup checks on Linux."""
import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

import websockets

from test_dx_downgrade import _ports, journals

CURRENT = Path(os.environ["Q11_CURRENT"]).resolve(strict=True)
LEGACY = Path(os.environ["Q11_LEGACY"]).resolve(strict=True)
ROOT = Path(os.environ["Q11_RESULTS"]).resolve(strict=True)
ENV = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
ENV.update(RUST_LOG="volts_broker::server=info", TOKIO_WORKER_THREADS="2")
TX = dict(op="TRANSACT", rid="tx", topic="orders", producerId="client", producerSeq="1",
          txnId="first", receipt="local-durable",
          entries=[dict(kind="put", key=k, data={"qty": i}) for i, k in enumerate("ABC", 1)])


def command(binary, folder, *extra):
    ws, admin = _ports()
    args = [binary, "--ws-bind", f"127.0.0.1:{ws}", "--admin-bind", f"127.0.0.1:{admin}"]
    if folder:
        args.extend(["--data-dir", folder])
    return [*args, *extra], ws, admin


async def read(ws):
    async with asyncio.timeout(10):
        while True:
            reply = json.loads(await ws.recv())
            if reply["op"] != "HEARTBEAT":
                return reply


async def call(ws, **request):
    await ws.send(json.dumps(request))
    reply = await read(ws)
    if reply.get("rid") != request["rid"]:
        raise AssertionError(reply)
    return reply


@asynccontextmanager
async def broker(folder, fault=None):
    args, port, admin = command(CURRENT, folder, "--transactions")
    env = ENV.copy()
    if fault:
        env["VOLTS_FAILPOINT"] = fault
    log = folder.parent / (folder.name + "-" + (fault or "normal") + ".log")
    with log.open("ab") as sink:
        start = sink.tell()
        child = subprocess.Popen(args, env=env, stdout=sink, stderr=subprocess.STDOUT)
        try:
            async with asyncio.timeout(20):
                while True:
                    text = log.read_bytes()[start:].decode(errors="replace")
                    if child.poll() is not None:
                        raise AssertionError(text[-1000:])
                    if (f"websocket listening on ws://127.0.0.1:{port}" in text and
                            f"admin listening on 127.0.0.1:{admin}" in text):
                        break
                    await asyncio.sleep(0.02)
            async with websockets.connect(f"ws://127.0.0.1:{port}/v1/ws") as ws:
                welcome = await call(ws, op="HELLO", rid="h", versions=[1], capabilities=[
                    "dx_extensions_v1", "dx_txn_v1", "dx_history_v1", "dx_read_v1",
                    "dx_query_v1", "dx_live_query_v1", "dx_query_reset_v1", "strict_receipt"])
                if welcome["extensions"]["dx_txn_v1"]["version"] != 1:
                    raise AssertionError(welcome)
                yield ws
        finally:
            child.kill()
            if child.wait(timeout=10) != -9:
                raise AssertionError(f"unexpected exit for {folder}, see {log}")


def versions(folder):
    return [int.from_bytes(p.read_bytes()[4:8], "little")
            for p in sorted(folder.rglob("segment-*.log"))]


def refuse(binary, folder, message, *options):
    args, _, _ = command(binary, folder, *options)
    result = subprocess.run(args, env=ENV, capture_output=True, timeout=15, text=True)
    if result.returncode != 1 or message not in (result.stdout + result.stderr).lower():
        raise AssertionError((result.returncode, result.stdout[-400:], result.stderr[-400:]))


class Transactions(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = ROOT / self._testMethodName
        self.folder.mkdir()

    async def verify(self, ws, present):
        image = await call(ws, op="GET_MANY", rid="state", topic="orders", keys=list("SABC"))
        self.assertEqual(image["cut"]["offset"], "4" if present else "1", image)
        self.assertEqual([item["row"]["data"]["qty"] if item["found"] else None
                          for item in image["items"]],
                         [7, 1, 2, 3] if present else [7, None, None, None])

    async def test_q11_03_journal_transition(self):
        self.assertFalse(CURRENT.samefile(LEGACY))
        seed = self.folder / "v1"
        async with broker(seed) as ws:
            ack = await call(ws, op="PUBLISH", rid="p", topic="orders", key="S",
                             data={"qty": 7}, receipt="DURABLE")
            self.assertEqual(ack["achieved"], "DURABLE")
        self.assertEqual(versions(seed), [1])
        for fault in ("before_segment_rotate", "after_segment_rotate", "before_append",
                      "after_append", "before_sync", "after_sync", None):
            with self.subTest(fault=fault):
                path = shutil.copytree(seed, self.folder / (fault or "committed"))
                async with broker(path, fault) as ws:
                    await self.verify(ws, False)
                    result = await call(ws, **TX)
                    if fault:
                        self.assertEqual(result.get("code"), "OUTCOME_UNKNOWN", result)
                    else:
                        self.assertEqual(result["achieved"], "DURABLE")
                print(fault, versions(path), result, flush=True)
                self.assertEqual(versions(path), [1] if fault == "before_segment_rotate" else [1, 65537])
                async with broker(path) as ws:
                    present = fault in ("before_sync", "after_sync", None)
                    await self.verify(ws, present)
                    retry = await call(ws, **TX)
                    self.assertEqual(retry["duplicate"], present, retry)
                    self.assertEqual(retry["cut"]["offset"], "4")
                    self.assertEqual(retry["achieved"], "DURABLE")
                    await self.verify(ws, True)
        copy = shutil.copytree(self.folder / "committed", self.folder / "downgrade")
        before = journals(copy)
        self.assertTrue(before)
        await asyncio.to_thread(refuse, LEGACY, copy, "unsupported format version")
        self.assertEqual(journals(copy), before)

    async def test_q11_04_no_interior_cut(self):
        path = self.folder / "live"
        async with broker(path) as ws:
            decision = await call(ws, **TX)
            self.assertEqual(decision["cut"]["offset"], "3")
        for offset in ("1", "2"):
            async with broker(path) as ws:
                generation = decision["generation"]
                history = await call(ws, op="QUERY_AS_OF", topic="orders", rid="past",
                                     plan={}, asOf=dict(generation=generation, offset=offset))
                self.assertEqual(history.get("code"), "NOT_COMMIT_BOUNDARY", history)
                cut = dict(decision["cut"], offset=offset)
                live = await call(ws, op="SUBSCRIBE_QUERY", topic="orders", rid="live",
                                  sid="current", start="after", checkpoint=cut, plan={"limit": 3})
                self.assertEqual(live.get("recovery"), dict(mode="snapshot", reason="POSITION_CHANGED"), live)
                self.assertEqual(live["sourceCut"], [decision["cut"]])
                self.assertEqual((await read(ws))["op"], "SNAPSHOT_BEGIN")
                rows = []
                while True:
                    frame = await read(ws)
                    if frame["op"] == "SNAPSHOT_END":
                        self.assertEqual(frame["cut"], decision["cut"])
                        break
                    self.assertEqual(frame["op"], "ROWS", frame)
                    rows.extend((r["key"], r["data"]["qty"]) for r in frame["rows"])
                self.assertEqual(sorted(rows), list(zip("ABC", range(1, 4))))

    async def test_q11_05_refusals(self):
        for name, options in [("volatile", []), ("cluster", ["--cluster-dir", self.folder / "lease"]),
                              ("sync", ["--replication-sync-ack"]), ("demo", ["--demo"])]:
            with self.subTest(mode=name):
                path = None if name == "volatile" else self.folder / name
                await asyncio.to_thread(refuse, CURRENT, path, "transactions require local journaled storage",
                                        "--transactions", *options)
        async with broker(self.folder / "local") as ws:
            self.assertEqual((await call(ws, **TX))["achieved"], "DURABLE")


if __name__ == "__main__":
    for binary in (CURRENT, LEGACY):
        with binary.open("rb") as stream:
            print(binary, hashlib.file_digest(stream, "sha256").hexdigest())
    unittest.main()
