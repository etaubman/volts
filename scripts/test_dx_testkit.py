"""Exercise the test fixture itself against the compiled loopback broker."""
import asyncio
import json
import websockets
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import socket
import sys
import time
from threading import Barrier, BrokenBarrierError
import unittest
from unittest.mock import patch
from contextlib import ExitStack

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients" / "python"))
from volts_client import VoltsDisconnectError, VoltsError
from volts_client.testkit import VoltsTestBroker, _ports

BINARY = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve() / "debug" / ("volts-broker.exe" if os.name == "nt" else "volts-broker")


def order(key, qty):
    return {"orderId":key, "qty":str(qty), "filled":"0", "status":"WORKING", "region":"EMEA"}


def run_parallel(count, exercise):
    """Keep peers alive at the barrier and surface the worker that broke it."""
    barrier = Barrier(count, timeout=30)

    def once(i):
        try:
            return exercise(i, barrier)
        except BaseException:
            barrier.abort()
            raise

    with ThreadPoolExecutor(max_workers=count) as pool:
        workers = [pool.submit(once, i) for i in range(count)]
    # map() raises in submission order. An early waiter can mask the actual
    # launch or seed failure of a later worker with BrokenBarrierError.
    for worker in workers:
        if not isinstance(worker.exception(), BrokenBarrierError):
            worker.result()
    return [worker.result() for worker in workers]


class BrokerLifecycle(unittest.TestCase):
    def test_no_attach_or_external_fault(self):
        with self.assertRaises(FileNotFoundError):
            VoltsTestBroker(BINARY.with_name("absent-test-broker"))
        with self.assertRaises(TypeError):
            VoltsTestBroker(BINARY, url="ws://example.invalid/")
        with self.assertRaises(RuntimeError):
            VoltsTestBroker(BINARY).restart(crash=True)

    def test_cleanup_on_failure(self):
        with self.assertRaisesRegex(AssertionError, "intentional"):
            with VoltsTestBroker(BINARY) as owned:
                path = owned.directory
                proc = owned._child
                raise AssertionError("intentional")
        self.assertFalse(path.exists())
        self.assertIsNotNone(proc.poll())
        owned.close()

    @patch.dict(os.environ, {"RUST_LOG": "volts_broker::server=off"})
    def test_foreign_listeners_cannot_signal_child_readiness(self):
        # Simulate another process winning both binds after _ports returns.
        # Both probes would connect while our child was still starting.
        with ExitStack() as stack:
            listeners = [stack.enter_context(socket.socket()) for _ in range(2)]
            for listener in listeners:
                listener.bind(("127.0.0.1", 0))
                listener.listen()
            taken = tuple(listener.getsockname()[1] for listener in listeners)
            with patch("volts_client.testkit._ports", side_effect=[taken, _ports()]):
                with VoltsTestBroker(BINARY) as broker:
                    self.assertNotEqual(broker.endpoint, f"ws://127.0.0.1:{taken[0]}/v1/ws")
                    asyncio.run(broker.seed({"a": order("a", 1)}))
            for listener in listeners:
                listener.setblocking(False)
                with self.assertRaises(BlockingIOError):
                    listener.accept()

    def test_peer_failure_survives_barrier_abort(self):
        def exercise(i, barrier):
            if i == 19:
                raise RuntimeError("last worker failed before rendezvous")
            barrier.wait()

        with self.assertRaisesRegex(RuntimeError, "last worker failed"):
            run_parallel(20, exercise)

    def test_parallel_sessions(self):
        count = 20

        def exercise(i, barrier):
            with VoltsTestBroker(BINARY, timeout=25) as broker:
                path = broker.directory
                child = broker._child
                url = broker.endpoint
                signature = asyncio.run(broker.seed({"a": order("a",i)}))
                barrier.wait()
            self.assertFalse(path.exists())
            self.assertIsNotNone(child.poll())
            return url, signature, path

        answers = run_parallel(count, exercise)
        for column in zip(*answers):
            self.assertEqual(len(set(column)),count)

    def test_restart_at_observed_durable_receipt(self):
        rows = {"A":order("A",9007199254740993),"B":order("B",7)}
        with VoltsTestBroker(BINARY, journaled=True) as broker:
            signature = asyncio.run(broker.seed(rows, floor="DURABLE"))
            broker.restart(crash=True)
            self.assertEqual(broker.faults[0]["event"], "kill")
            self.assertIsNotNone(broker.faults[0]["exit"])
            self.assertEqual(asyncio.run(broker.assert_state(rows)),signature)

    def test_ack_loss_and_crash_preserve_identity(self):
        async def exercise(broker):
            identity = {"producer_id":broker.run_id, "producer_seq":1}
            row = order("X",9)
            async with broker.drop_ack("lost",strict_receipt=True) as writer:
                self.assertEqual((await writer.publish("Y",order("Y",8),rid="delivered"))["level"],"APPLIED")
                with self.assertRaises(VoltsDisconnectError):
                    await writer.publish("X",row,rid="lost",**identity)
            self.assertEqual(len(broker.faults),1)
            event = broker.faults[0]
            self.assertEqual(event["event"],"drop-ack")
            self.assertEqual(event["achieved"],"DURABLE")
            self.assertEqual(event["offset"],"2")
            await asyncio.to_thread(broker.restart,crash=True)
            async with broker.client(strict_receipt=True) as fresh:
                result = await fresh.publish("X",row,rid="retry",**identity)
                self.assertIs(result["duplicate"],True)
                self.assertEqual(result["offset"],event["offset"])
                self.assertEqual(result["achieved"],"DURABLE")
                with self.assertRaises(VoltsError) as refused:
                    await fresh.publish("X",order("X",10),rid="conflict",**identity)
                self.assertEqual(refused.exception.frame["code"],"SEQUENCE_CONFLICT")
                self.assertEqual((await fresh.topic("orders").count()).cut.offset,2)
            await broker.assert_state({"X":row,"Y":order("Y",8)})
        with VoltsTestBroker(BINARY, journaled=True) as broker:
            asyncio.run(exercise(broker))

    def test_two_topic_join_rebuilds_the_same_projection_after_crash(self):
        async def read(broker, kind):
            async with websockets.connect(broker.endpoint) as ws:
                async def frame(expected):
                    async with asyncio.timeout(5):
                        while True:
                            message = json.loads(await ws.recv())
                            if message["op"] != "HEARTBEAT":
                                self.assertEqual(message["op"], expected, message)
                                return message

                await ws.send(json.dumps({"op": "HELLO", "rid": "h", "versions": [1],
                                          "client": "restore-join",
                                          "capabilities": ["dx_extensions_v1", "dx_join_v1"]}))
                await frame("WELCOME")
                plan = {"op": "SUBSCRIBE_JOIN", "rid": "join", "sid": "book",
                        "leftTopic": "orders", "rightTopic": "instruments",
                        "leftKey": "/symbol", "rightKey": "/symbol", "kind": kind, "maxMatchesPerLeft": 1,
                        "select": [{"source":"left","path":"/qty","as":"qty"},
                                   {"source":"right","path":"/venue","as":"market"}]}
                await ws.send(json.dumps(plan))
                accepted = await frame("ACCEPTED")
                begin = await frame("SNAPSHOT_BEGIN")
                self.assertEqual(accepted["sourceCut"], begin["sourceCut"])
                size = 3 if kind == "left" else 2
                rows = []
                for _ in range(size):
                    rows.extend((await frame("ROWS"))["rows"])
                end = await frame("SNAPSHOT_END")
                self.assertEqual(end["count"], size)
                self.assertEqual(end["sourceCut"], begin["sourceCut"])
                self.assertEqual([c["topic"] for c in end["sourceCut"]], ["orders","instruments"])
                self.assertEqual([c["offset"] for c in end["sourceCut"]], ["3","1"])
                expected = {"A":"X","B":"X","C":None} if kind == "left" else {"A":"X","B":"X"}
                self.assertEqual({r["key"]: r["data"]["market"] for r in rows}, expected)
                return json.dumps([rows, end["sourceCut"]], sort_keys=True, separators=(",",":"))

        async def write_sources(broker):
            async with broker.client(strict_receipt=True) as writer:
                for source, key, data in [
                    ("orders", "A", {"symbol":"IBM", "qty":1}),
                    ("orders", "B", {"symbol":"IBM", "qty":2}),
                    ("orders", "C", {"symbol":"MSFT", "qty":3}),
                    ("instruments", "r", {"symbol":"IBM", "venue":"X"}),
                ]:
                    receipt = await writer.publish(key, data, topic=source)
                    self.assertEqual(receipt["achieved"], "DURABLE")

        with VoltsTestBroker(BINARY, journaled=True) as broker:
            asyncio.run(write_sources(broker))
            before = {kind:asyncio.run(read(broker, kind)) for kind in ["inner","left"]}
            broker.restart(crash=True)
            # Subscribe before any publisher can warm the reference engine.
            for kind, image in before.items():
                self.assertEqual(asyncio.run(read(broker,kind)), image)

    def test_transaction_after_crash_and_unobserved_receipt(self):
        async def exercise(broker):
            async def request(ws, frame):
                await ws.send(json.dumps(frame))
                while True:
                    reply = json.loads(await asyncio.wait_for(ws.recv(), 4))
                    if reply["op"] != "HEARTBEAT":
                        self.assertEqual(reply.get("rid"), frame["rid"])
                        return reply

            async def session(ws):
                hello = await request(ws, {"op":"HELLO", "rid":"h", "versions":[1],
                                           "capabilities":["dx_extensions_v1", "dx_read_v1", "dx_txn_v1"]})
                self.assertEqual(hello["extensions"]["dx_txn_v1"]["version"], 1)

            keys = [f"TX-{i}" for i in range(32)]
            tx = {"op":"TRANSACT", "rid":"unseen", "producerId":"crash",
                  "producerSeq":"1", "txnId":"allocate", "topic":"orders", "receipt":"local-durable",
                  "entries":[{"kind":"put", "key":key, "data":order(key, i+1), "expectedVersion":"0"}
                             for i, key in enumerate(keys)]}
            async with websockets.connect(broker.endpoint) as ws:
                await session(ws)
                await ws.send(json.dumps(tx))
                # Observe the whole new cut through a separate session while
                # leaving the originating socket's response unread.
                async with broker.client() as reader:
                    async with asyncio.timeout(5):
                        while True:
                            count = await reader.topic("orders").count()
                            self.assertIn(count.value, (0, len(keys)))
                            if count.value == len(keys):
                                break
                            await asyncio.sleep(0.005)
                await asyncio.to_thread(broker.restart, crash=True)

            async with websockets.connect(broker.endpoint) as ws:
                await session(ws)
                retry = await request(ws, {**tx, "rid":"reconnected"})
                self.assertIs(retry.get("duplicate"), True, retry)
                self.assertEqual(retry["achieved"], "DURABLE")
                self.assertEqual([e["offset"] for e in retry["entries"]],
                                 [str(n) for n in range(1,len(keys)+1)])
                tx["entries"][0]["data"]["desk"] = "other"
                self.assertEqual((await request(ws, tx))["code"], "SEQUENCE_CONFLICT")
                read = await request(ws, {"op":"GET_MANY","rid":"c","topic":"orders","keys":keys})
                self.assertEqual(read["cut"]["offset"], str(len(keys)))
                for i, item in enumerate(read["items"]):
                    self.assertEqual(item["row"]["data"], order(keys[i], i+1))
        with VoltsTestBroker(BINARY, journaled=True, transactions=True) as broker:
            asyncio.run(exercise(broker))

    def test_index_rebuilt_after_crash_matches_saved_rows(self):
        index = {"name":"qty","topic":"orders","fields":["/qty"],"type":"number",
                 "kind":"ordered","maxKeys":1024,"maxBytes":8*1024*1024}
        async def read(broker):
            plan = {"filter":{"v":1,"field":"/qty","op":"gte","value":{"type":"int","value":"9007199254741120"}}}
            async with broker.client() as c:
                orders = c.topic("orders")
                async with asyncio.timeout(8):
                    while True:
                        detail = await orders.explain(plan)
                        if detail["strategy"] == "index":
                            break
                        self.assertEqual(detail["index"]["state"], "BUILDING")
                        await asyncio.sleep(0.01)
                self.assertEqual(detail["index"]["watermark"],"260")
                self.assertEqual(detail["index"]["entries"],260)
                pages = [p async for p in orders.pages(plan,page_size=31)]
                return [r.key for p in pages for r in p.value]
        with VoltsTestBroker(BINARY,journaled=True,query_indexes=[index]) as broker:
            orders = {f"O{i:04}":order(f"O{i:04}", 9007199254740992+i) for i in range(260)}
            asyncio.run(broker.seed(orders,floor="DURABLE"))
            expected = list(orders)[128:]
            self.assertEqual(asyncio.run(read(broker)),expected)
            broker.restart(crash=True)
            self.assertEqual(asyncio.run(read(broker)),expected)

    def test_durable_as_of_survives_restart_and_cursor_cancel(self):
        async def run(broker):
            import hashlib

            async with broker.client(strict_receipt=True) as writer:
                for i in range(45):
                    receipt = await writer.publish(f"row{i%15:02}",order(f"row{i%15:02}",i))
                    self.assertEqual(receipt["achieved"],"DURABLE")
                table = writer.topic("orders")
                stamp = (await table.get("row01")).cut
                self.assertEqual(stamp.offset,45)

                async def digest(topic):
                    rows = {}
                    async for page in topic.as_of(stamp,{},page_size=2):
                        self.assertEqual(page.cut,stamp)
                        for row in page.value:
                            self.assertNotIn(row.key,rows)
                            rows[row.key] = [row.version,row.data]
                    self.assertEqual(len(rows),15)
                    encoded=json.dumps(rows,sort_keys=True,separators=(",",":")).encode("utf8")
                    return hashlib.sha256(encoded).hexdigest()

                baseline=await digest(table)
                for i in range(15):
                    post=await writer.publish(f"row{i:02}",order(f"row{i:02}",i+1000))
                    self.assertEqual(post["achieved"],"DURABLE")
            await asyncio.to_thread(broker.restart,crash=True)
            async with broker.client() as opened:
                recovered=opened.topic("orders")
                self.assertEqual(await digest(recovered),baseline)
                self.assertEqual((await recovered.get("row01")).value.data["qty"],"1001")
                for _ in range(6):
                    cursor=recovered.as_of(stamp,{},page_size=1)
                    self.assertEqual((await anext(cursor)).cut,stamp)
                    await cursor.aclose()
                self.assertEqual(await digest(recovered),baseline)
        with VoltsTestBroker(BINARY,journaled=True) as broker:
            asyncio.run(run(broker))

    def test_exact_time_and_offset_give_the_same_rows(self):
        async def run(owned):
            async with owned.client() as c:
                orders = c.topic("orders")
                await c.publish("X",order("X",1))
                first = (await orders.get("X")).cut
                await c.publish("X",order("X",2))
                # Python's Windows wall clock may be coarser than the
                # broker clock. Bracket the sample with distinct host ticks.
                async def tick():
                    prior = time.time_ns()
                    while time.time_ns() <= prior:
                        await asyncio.sleep(0.001)
                    return time.time_ns()
                before = await asyncio.wait_for(tick(),1)
                await asyncio.wait_for(tick(),1)
                await c.publish("X",order("X",3))
                await c.publish("Y",order("Y",4))
                async def image(stamp):
                    return [p async for p in orders.as_of_time(first.generation,stamp,{},page_size=1)]
                earlier = await image(before)
                self.assertEqual(earlier[0].cut.offset,2)
                self.assertEqual(earlier[0].value[0].data["qty"],"2")
                self.assertEqual((await image(-1))[0].value,[])
                newest = await image(2**64-1)
                self.assertEqual([r.key for p in newest for r in p.value],["X","Y"])
                self.assertEqual(newest[0].cut,newest[1].cut)
                with self.assertRaises(ValueError):
                    await image(2**64)
        with VoltsTestBroker(BINARY,exact_history=True) as fixture:
            asyncio.run(run(fixture))

    def test_state_and_positions(self):
        async def use(broker):
            rows = {"A":order("A",3)}
            await broker.seed(rows)
            async with broker.client() as client:
                cut = (await client.topic("orders").get("A")).cut
            self.assertEqual(await broker.wait_for_cut(cut),cut)
            with self.assertRaises(AssertionError):
                await broker.assert_state({"A":order("A",4)})
        with VoltsTestBroker(BINARY) as broker:
            asyncio.run(use(broker))


if __name__ == "__main__":
    unittest.main()
