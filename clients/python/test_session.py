"""Exercise real WebSockets with deterministic delivery order and broker errors."""

import asyncio
import json
import unittest

import websockets

from volts_client import VoltsError, VoltsSession


class SessionTest(unittest.IsolatedAsyncioTestCase):
    async def connect(self, handler) -> VoltsSession:
        async def serve(ws):
            hello = json.loads(await ws.recv())
            await ws.send(json.dumps({"op": "WELCOME", "rid": hello["rid"], "version": 1}))
            await handler(ws)

        server = await websockets.serve(
            serve, "127.0.0.1", 0, subprotocols=["flux.json.v1"],
        )
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/ws"
        session = VoltsSession(url, timeout=2)
        await session.open()
        self.addAsyncCleanup(session.close)
        return session

    async def test_snapshot_and_early_delivery(self):
        async def handler(ws):
            sub = json.loads(await ws.recv())
            for msg in [
                {"op": "ACCEPTED", "rid": sub["rid"]},
                {"op": "SNAPSHOT_BEGIN"},
                {"op": "ROWS", "rows": [{"key": "A"}]},
                {"op": "UPSERT", "sid": "other", "key": "B"},
                {"op": "ROWS", "rows": [{"key": "C"}]},
                {"op": "SNAPSHOT_END", "count": "2"},
            ]:
                await ws.send(json.dumps({"sid": sub["sid"], "epoch": 1, **msg}))
            pub = json.loads(await ws.recv())
            await ws.send(json.dumps({"op": "UPSERT", "sid": "orders", "key": pub["key"]}))
            await ws.send(json.dumps({"op": "ACK", "rid": pub["rid"], "offset": "17"}))

        session = await self.connect(handler)
        rows = await session.subscribe_sow("orders")
        self.assertEqual(rows, [{"key": "A"}, {"key": "C"}])
        ack = await session.publish("A", {"filled": 3})
        self.assertEqual(ack["offset"], "17")
        self.assertEqual((await session.receive())["sid"], "other")
        self.assertEqual((await session.receive())["key"], "A")

    async def test_concurrent_publish_replies_are_correlated_by_rid(self):
        async def handler(ws):
            writes = [json.loads(await ws.recv()) for _ in range(2)]
            for pub in reversed(writes):
                await ws.send(json.dumps({"op": "ACK", "rid": pub["rid"], "key": pub["key"]}))

        session = await self.connect(handler)
        replies = await asyncio.gather(session.publish("A", {}), session.publish("B", {}))
        self.assertEqual([r["key"] for r in replies], ["A", "B"])

    async def test_missing_rows_cannot_produce_a_complete_snapshot(self):
        async def handler(ws):
            sub = json.loads(await ws.recv())
            for msg in [
                {"op": "ACCEPTED", "rid": sub["rid"]},
                {"op": "SNAPSHOT_BEGIN"},
                {"op": "SNAPSHOT_END", "count": "1"},
            ]:
                await ws.send(json.dumps({"sid": sub["sid"], "epoch": 1, **msg}))

        session = await self.connect(handler)
        with self.assertRaisesRegex(ValueError, "incomplete snapshot"):
            await session.subscribe_sow("orders")

    async def test_broker_error_and_disconnect(self):
        async def handler(ws):
            sub = json.loads(await ws.recv())
            await ws.send(json.dumps({"op": "ERROR", "rid": sub["rid"], "code": "BAD_SCHEMA"}))
            await ws.recv()  # Drop the connection before the publisher gets a reply.

        session = await self.connect(handler)
        with self.assertRaises(VoltsError) as error:
            await session.subscribe_sow("bad")
        self.assertEqual(error.exception.frame["code"], "BAD_SCHEMA")
        with self.assertRaises(ConnectionError):
            await session.publish("A", {})


if __name__ == "__main__":
    unittest.main()
