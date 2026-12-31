"""Exercise real WebSockets with deterministic delivery order and broker errors."""

import asyncio
import json
import unittest
from decimal import Decimal, localcontext

import websockets
from websockets.exceptions import ConnectionClosed

from volts_client import (
    VoltsDisconnectError,
    VoltsError,
    VoltsSession,
    VoltsTimeoutError,
    encode_frame, fixed_decimal,
)
from volts_client.session import run_live_smoke


async def send(ws, **frame):
    await ws.send(json.dumps(frame))


async def receive(ws):
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=5))


class SessionTest(unittest.IsolatedAsyncioTestCase):
    async def listen(self, handler) -> str:
        # Re-raise server-side assertion failures instead of swallowing them in the WS task.
        errors = []

        async def serve(ws):
            try:
                await handler(ws)
            except Exception as error:
                errors.append(error)

        def check_server():
            if errors:
                raise errors[0]

        server = await websockets.serve(
            serve, "127.0.0.1", 0, subprotocols=["flux.json.v1"],
        )
        self.addCleanup(check_server)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        return f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/ws"

    async def connect(self, handler, *, timeout=2) -> VoltsSession:
        async def handshake(ws):
            hello = await receive(ws)
            await send(ws, op="WELCOME", rid=hello["rid"], version=1)
            await handler(ws)

        session = VoltsSession(await self.listen(handshake), timeout=timeout)
        self.addAsyncCleanup(session.close)
        await session.open()
        return session

    def test_exact_decimal_has_no_context_rounding(self):
        with localcontext() as ctx:
            ctx.prec = 4
            value = Decimal("123456789012345678901234567890123456.00")
            self.assertEqual(fixed_decimal(value, 38, 2), str(value))
            self.assertEqual(fixed_decimal(Decimal("-0.75"), 2, 2), "-0.75")
            for bad in ("100.00", "-0.00", "1.2", "1.200", "1E+300", "NaN", "Infinity"):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    fixed_decimal(Decimal(bad), 4, 2)

    async def test_two_snapshots_and_writes_reconnect_with_fresh_routes(self):
        connections = 0

        async def handler(ws):
            nonlocal connections
            connections += 1
            hello = await receive(ws)
            self.assertEqual(hello["client"], "north")
            await send(ws, op="WELCOME", rid=hello["rid"], version=1)
            if connections == 1:
                requests = [await receive(ws) for _ in range(4)]
                reads = [f for f in requests if f["op"] == "SUBSCRIBE"]
                writes = [f for f in requests if f["op"] == "PUBLISH"]
                self.assertEqual(len(reads), 2)
                self.assertEqual(len(writes), 2)
                for sub in reads:
                    await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
                    await send(ws, op="SNAPSHOT_BEGIN", sid=sub["sid"], epoch=1)
                for write in reversed(writes):
                    self.assertEqual(write["data"]["price"], "9007199254740993.00")
                    await send(ws, op="ACK", rid=write["rid"], key=write["key"])
                for sub in reads:
                    await send(ws, op="ROWS", sid=sub["sid"], epoch=1, rows=[{"key": sub["sid"]}])
                for sub in reversed(reads):
                    await send(ws, op="SNAPSHOT_END", sid=sub["sid"], epoch=1, count="1")
                return
            sub = await receive(ws)
            self.assertEqual(sub["op"], "SUBSCRIBE")
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid="east", epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid="east", epoch=1)
            await send(ws, op="ROWS", sid="east", epoch=1, rows=[{"key":"fresh"}])
            await send(ws, op="SNAPSHOT_END", sid="east", epoch=1, count="1")
            await ws.wait_closed()

        session = VoltsSession(await self.listen(handler), client="north", timeout=2)
        self.addAsyncCleanup(session.close)
        await session.open()
        price = fixed_decimal(Decimal("9007199254740993.00"), 18, 2)
        east, west, left, right = await asyncio.gather(
            session.subscribe_sow("east"), session.subscribe_sow("west"),
            session.publish("A", {"price":price}), session.publish("B", {"price":price}))
        self.assertEqual((east, west), ([{"key":"east"}], [{"key":"west"}]))
        self.assertEqual((left["key"], right["key"]), ("A", "B"))
        with self.assertRaises(VoltsDisconnectError):
            await asyncio.wait_for(session.receive(), 2)
        fresh = await session.reconnect()
        self.addAsyncCleanup(fresh.close)
        self.assertEqual(await fresh.subscribe_sow("east"), [{"key":"fresh"}])
        self.assertEqual(connections, 2)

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
        with self.assertRaises(VoltsDisconnectError) as disconnected:
            await session.publish("A", {})
        self.assertEqual(disconnected.exception.code, "DISCONNECTED")

    async def test_context_negotiates_token_and_closes_even_on_failure(self):
        async def handler(ws):
            self.assertEqual(ws.subprotocol, "flux.json.v1")
            hello = await receive(ws)
            self.assertEqual(hello, {
                "op": "HELLO", "client": "publisher", "versions": [1], "rid": "hello-1",
                "capabilities": ["snapshot", "progress"], "token": "test-token",
            })
            await send(ws, op="WELCOME", rid=hello["rid"], version=1)
            await ws.wait_closed()

        session = VoltsSession(await self.listen(handler), client="publisher", token="test-token")
        with self.assertRaisesRegex(RuntimeError, "application"):
            async with session as opened:
                self.assertIs(opened, session)
                with self.assertRaisesRegex(RuntimeError, "new VoltsSession"):
                    await session.open()
                raise RuntimeError("application")
        with self.assertRaises(VoltsDisconnectError):
            await session.receive()

    async def test_invalid_handshake_closes_socket(self):
        async def handler(ws):
            hello = await receive(ws)
            self.assertNotIn("token", hello)
            await send(ws, op="WELCOME", rid=hello["rid"], version=2)
            await asyncio.wait_for(ws.wait_closed(), timeout=5)

        session = VoltsSession(await self.listen(handler))
        with self.assertRaisesRegex(ValueError, "protocol version"):
            await session.open()

    async def test_operations_before_open(self):
        session = VoltsSession("ws://127.0.0.1:0/v1/ws")
        await session.close()
        for op in (session.receive(), session.publish("a", {}), session.on_data(self.fail)):
            with self.assertRaises(VoltsDisconnectError):
                await op

    async def test_unexpected_reply_and_unsolicited_error(self):
        async def handler(ws):
            request = await receive(ws)
            await send(ws, op="PONG", rid=request["rid"])
            await send(ws, op="ERROR", code="UNKNOWN_SUB", sid="other")

        session = await self.connect(handler)
        with self.assertRaisesRegex(RuntimeError, "expected ACK, got PONG"):
            await session.publish("A", {})
        with self.assertRaises(VoltsError) as error:
            await session.receive()
        self.assertEqual(error.exception.frame["code"], "UNKNOWN_SUB")
        for _ in range(2):
            with self.assertRaises(VoltsDisconnectError):
                await session.receive()

    async def test_invalid_frames_disconnect_and_fail_pending_work(self):
        for invalid in ("invalid JSON", "[]", '{"op":0}', '{"op":""}'):
            with self.subTest(invalid=invalid):
                async def handler(ws):
                    await receive(ws)
                    await ws.send(invalid)

                session = await self.connect(handler)
                with self.assertRaises((ValueError, VoltsDisconnectError)):
                    await session.publish("A", {})
                with self.assertRaises((ValueError, VoltsDisconnectError)):
                    await session.receive()

    async def test_already_delivered_ack_survives_an_invalid_following_frame(self):
        async def handler(ws):
            request = await receive(ws)
            await send(ws, op="ACK", rid=request["rid"], offset="77")
            await ws.send("null")

        session = await self.connect(handler)
        self.assertEqual((await session.publish("A", {}))["offset"], "77")
        with self.assertRaisesRegex(ValueError, "invalid Volts frame"):
            await session.receive()

    async def test_one_pending_request_per_id_and_snapshot_per_subscription(self):
        started = asyncio.Event()
        finish = asyncio.Event()

        async def handler(ws):
            sub = await receive(ws)
            self.assertEqual(sub["topic"], "quotes")
            self.assertEqual(sub["where"], "/region = 'APAC'")
            self.assertEqual(sub["mode"], "snapshot_live")
            started.set()
            await asyncio.wait_for(finish.wait(), timeout=5)
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid="book", epoch=31)
            await send(ws, op="SNAPSHOT_BEGIN", sid="book", epoch=31)
            await send(ws, op="SNAPSHOT_END", sid="book", epoch=31, count="0")
            stop = await receive(ws)
            self.assertEqual((stop["op"], stop["sid"], stop["epoch"]), ("UNSUBSCRIBE", "book", 31))
            await send(ws, op="END", sid="book", epoch=31)
            await send(ws, op="ACK", rid=stop["rid"])

        session = await self.connect(handler)
        pending = asyncio.create_task(session.subscribe_sow(
            "book", topic="quotes", where="/region = 'APAC'", rid="first",
        ))
        await asyncio.wait_for(started.wait(), timeout=5)
        with self.assertRaisesRegex(ValueError, "nonempty and unique"):
            await session.publish("A", {}, rid="first")
        with self.assertRaisesRegex(ValueError, "in progress"):
            await session.subscribe_sow("book")
        finish.set()
        self.assertEqual(await pending, [])
        self.assertEqual((await session.unsubscribe("book"))["op"], "ACK")
        self.assertEqual((await session.receive())["op"], "END")
        with self.assertRaisesRegex(ValueError, "unknown subscription"):
            await session.unsubscribe("book")

    async def test_terminal_frames_abort_a_partial_snapshot(self):
        for terminal in ("ERROR", "GAP", "END"):
            with self.subTest(terminal=terminal):
                async def handler(ws):
                    sub = await receive(ws)
                    await send(ws, op="ACCEPTED", rid=sub["rid"], sid="book", epoch=1)
                    await send(ws, op="SNAPSHOT_BEGIN", sid="book", epoch=1)
                    await send(ws, op="ROWS", sid="book", epoch=1, rows=[{"key": "A"}])
                    await send(ws, op=terminal, sid="book", epoch=1)

                session = await self.connect(handler)
                with self.assertRaises(VoltsError) as error:
                    await session.subscribe_sow("book")
                self.assertEqual(error.exception.frame["op"], terminal)

    async def test_old_epoch_cannot_end_or_pollute_a_new_snapshot(self):
        async def handler(ws):
            sub = await receive(ws)
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid="book", epoch=2)
            await send(ws, op="SNAPSHOT_BEGIN", sid="book", epoch=2)
            await send(ws, op="ROWS", sid="book", epoch=1, rows=[{"key": "old"}])
            await send(ws, op="END", sid="book", epoch=1)
            await send(ws, op="HEARTBEAT", sid="book")
            await send(ws, op="PROGRESS", sid="book", epoch=2)
            await send(ws, op="SNAPSHOT_END", sid="book", epoch=2, count="0")

        session = await self.connect(handler)
        self.assertEqual(await session.subscribe_sow("book"), [])
        self.assertEqual((await session.receive())["op"], "HEARTBEAT")
        self.assertEqual((await session.receive())["op"], "PROGRESS")

    async def test_cancelling_a_wait_keeps_the_reader_and_other_requests_alive(self):
        started = asyncio.Event()

        async def handler(ws):
            first = await receive(ws)
            started.set()
            second = await receive(ws)
            await send(ws, op="ACK", rid=first["rid"], offset="1")
            await send(ws, op="ACK", rid=second["rid"], offset="2")

        session = await self.connect(handler)
        pending = asyncio.create_task(session.publish("A", {}, rid="first"))
        await asyncio.wait_for(started.wait(), timeout=5)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        ack = await session.publish("B", {}, rid="second")
        self.assertEqual(ack["offset"], "2")
        self.assertEqual((await session.receive())["rid"], "first")

    async def test_callback_skips_control_frames_and_stops_at_normal_close(self):
        async def handler(ws):
            for op in ("PONG", "UPSERT", "ACK", "REMOVE"):
                await send(ws, op=op)

        session = await self.connect(handler)
        deliveries = []
        await session.on_data(deliveries.append)
        self.assertEqual([m["op"] for m in deliveries], ["UPSERT", "REMOVE"])

    async def test_slow_consumer_can_drain_before_overflow_is_reported(self):
        closed = asyncio.Event()

        async def handler(ws):
            for index in range(1025):
                await send(ws, op="UPSERT", key=str(index))
            await ws.wait_closed()
            closed.set()

        session = await self.connect(handler)
        # Wait for the reader to observe overflow before draining its queue.
        await asyncio.wait_for(closed.wait(), timeout=5)
        for index in range(1024):
            self.assertEqual((await session.receive())["key"], str(index))
        with self.assertRaisesRegex(BufferError, "queue full"):
            await session.receive()

    async def test_unanswered_request_times_out(self):
        async def handler(ws):
            await receive(ws)
            await ws.wait_closed()

        session = await self.connect(handler, timeout=1)
        with self.assertRaises(VoltsTimeoutError) as timed_out:
            await session.publish("A", {})
        self.assertEqual(timed_out.exception.code, "TIMEOUT")

    async def test_local_encoding_error_releases_the_request_id(self):
        async def handler(ws):
            pub = await receive(ws)
            self.assertEqual(pub["data"], {"price": 7})
            await send(ws, op="ACK", rid=pub["rid"])

        session = await self.connect(handler)
        with self.assertRaisesRegex(ValueError, "nonempty"):
            await session.publish("A", {}, rid="")
        with self.assertRaisesRegex(ValueError, "nonempty"):
            await session.subscribe_sow("book", rid="")
        with self.assertRaises(ValueError):
            await session.publish("A", {"price": float("nan")}, rid="write")
        ack = await session.publish("A", {"price": 7}, rid="write")
        self.assertEqual(ack["rid"], "write")

    async def test_live_smoke_checks_identity_and_version(self):
        for version in ("8", "9"):
            with self.subTest(version=version):
                async def handler(ws):
                    hello = await receive(ws)
                    await send(ws, op="WELCOME", rid=hello["rid"], version=1)
                    sub = await receive(ws)
                    sid = sub["sid"]
                    await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
                    await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
                    await send(ws, op="SNAPSHOT_END", sid=sid, epoch=1, count="0")
                    pub = await receive(ws)
                    self.assertEqual(sub["where"], f"/key = '{pub['key']}'")
                    await send(ws, op="UPSERT", key="other", version="7")
                    await send(ws, op="UPSERT", key=pub["key"], version=version)
                    await send(ws, op="ACK", rid=pub["rid"], offset="8")

                url = await self.listen(handler)
                if version == "8":
                    await asyncio.to_thread(run_live_smoke, url)
                else:
                    with self.assertRaisesRegex(RuntimeError, "offset differs"):
                        await asyncio.to_thread(run_live_smoke, url)


    def test_compact_encoding_uses_utf8_and_falls_back_for_surrogates(self):
        unicode_payload = {"op": "PUBLISH", "key": "東京", "data": {"name": "東京"}}
        compact = encode_frame(unicode_payload)
        self.assertNotIn(" ", compact)
        self.assertIn("東京", compact)
        self.assertLess(len(compact), len(json.dumps(unicode_payload, allow_nan=False)))
        fallback = encode_frame({"op": "PUBLISH", "key": "bad\uD800"})
        self.assertIn("\\u", fallback)

    async def test_snapshot_sink_drains_pages_with_bounded_staging(self):
        gate = asyncio.Event()

        async def handler(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            for index in range(3):
                await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": str(index)}])
            await ws.send(json.dumps({"op": "UPSERT", "sid": sid, "key": "live"}))
            await send(ws, op="SNAPSHOT_END", sid=sid, epoch=1, count="3")
            await gate.wait()
            await send(ws, op="UPSERT", sid=sid, key="live", epoch=1)

        session = await self.connect(handler)
        seen: list[list[dict]] = []

        async def consume(page):
            seen.append(page)
            await asyncio.sleep(0)

        count = await session.subscribe_sow_sink("book", consume, max_staged_bytes=1024)
        self.assertEqual(count, 3)
        self.assertEqual([row["key"] for batch in seen for row in batch], ["0", "1", "2"])
        gate.set()
        self.assertEqual((await session.receive())["key"], "live")

    async def test_snapshot_sink_aborts_on_count_mismatch_and_staging_overflow(self):
        async def handler_mismatch(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "A"}])
            await send(ws, op="SNAPSHOT_END", sid=sid, epoch=1, count="2")

        session = await self.connect(handler_mismatch)
        with self.assertRaisesRegex(ValueError, "incomplete snapshot"):
            await session.subscribe_sow_sink("book", lambda rows: None, max_staged_bytes=4096)

        async def handler_overflow(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            huge = [{"key": "x", "payload": "y" * 512} for _ in range(8)]
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=huge)

        session = await self.connect(handler_overflow)
        with self.assertRaisesRegex(BufferError, "staging full"):
            await session.subscribe_sow_sink("tiny", lambda rows: None, max_staged_bytes=128)

    async def test_stale_epoch_rows_do_not_pollute_sink_snapshot(self):
        async def handler(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=2)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=2)
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "stale"}])
            await send(ws, op="ROWS", sid=sid, epoch=2, rows=[{"key": "fresh"}])
            await send(ws, op="SNAPSHOT_END", sid=sid, epoch=2, count="1")

        session = await self.connect(handler)
        rows: list[str] = []
        self.assertEqual(
            await session.subscribe_sow_sink("book", lambda page: rows.extend(r["key"] for r in page)),
            1,
        )
        self.assertEqual(rows, ["fresh"])

    async def test_interleaved_live_data_ack_and_two_snapshots(self):
        """Multiplexed reader: publish ACK and both subscriptions stay correlated."""
        gate = asyncio.Event()

        async def handler(ws):
            subs = [await receive(ws), await receive(ws)]
            subs.sort(key=lambda sub: sub["sid"])
            sub_a, sub_b = subs
            sid_a, sid_b = sub_a["sid"], sub_b["sid"]
            for sub in (sub_a, sub_b):
                await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
                await send(ws, op="SNAPSHOT_BEGIN", sid=sub["sid"], epoch=1)
                await send(ws, op="ROWS", sid=sub["sid"], epoch=1, rows=[{"key": sub["sid"]}])
            await send(ws, op="UPSERT", sid=sid_a, key="live-a", epoch=1)
            pub = await receive(ws)
            await send(ws, op="UPSERT", sid=sid_b, key="live-b", epoch=1)
            await send(ws, op="ACK", rid=pub["rid"], offset="9", key=pub["key"])
            await send(ws, op="SNAPSHOT_END", sid=sid_b, epoch=1, count="1")
            await send(ws, op="SNAPSHOT_END", sid=sid_a, epoch=1, count="1")
            gate.set()

        session = await self.connect(handler)
        pending_a = asyncio.create_task(session.subscribe_sow("sub-a"))
        pending_b = asyncio.create_task(session.subscribe_sow("sub-b"))
        await asyncio.sleep(0)  # let both SUBSCRIBE frames reach the peer first
        pending_pub = asyncio.create_task(session.publish("P", {"n": 1}))
        await asyncio.wait_for(gate.wait(), timeout=5)
        ack = await pending_pub
        self.assertEqual(ack["op"], "ACK")
        self.assertEqual(ack["offset"], "9")
        rows_a, rows_b = await asyncio.gather(pending_a, pending_b)
        self.assertEqual(rows_a, [{"key": "sub-a"}])
        self.assertEqual(rows_b, [{"key": "sub-b"}])

    async def test_snapshot_end_ordering_is_per_subscription(self):
        async def handler(ws):
            sub_a = await receive(ws)
            sub_b = await receive(ws)
            for sub in (sub_a, sub_b):
                await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
                await send(ws, op="SNAPSHOT_BEGIN", sid=sub["sid"], epoch=1)
                await send(
                    ws, op="ROWS", sid=sub["sid"], epoch=1,
                    rows=[{"key": sub["sid"], "n": len(sub["sid"])}],
                )
            await send(ws, op="SNAPSHOT_END", sid=sub_b["sid"], epoch=1, count="1")
            await send(ws, op="SNAPSHOT_END", sid=sub_a["sid"], epoch=1, count="1")

        session = await self.connect(handler)
        rows_a, rows_b = await asyncio.gather(
            session.subscribe_sow("alpha"),
            session.subscribe_sow("beta"),
        )
        self.assertEqual(rows_b[0]["key"], "beta")
        self.assertEqual(rows_a[0]["key"], "alpha")

    async def test_midflight_disconnect_fails_publish_and_subscriptions(self):
        async def handler(ws):
            sub = await receive(ws)
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sub["sid"], epoch=1)
            await ws.recv()  # publish
            await ws.close()

        session = await self.connect(handler)
        pending_sub = asyncio.create_task(session.subscribe_sow("book"))
        pending_pub = asyncio.create_task(session.publish("K", {"v": 1}))
        for pending in (pending_sub, pending_pub):
            with self.assertRaises(VoltsDisconnectError) as disconnected:
                await pending
            self.assertEqual(disconnected.exception.code, "DISCONNECTED")

    async def test_snapshot_rows_complete_only_on_matching_end_with_interleaved_traffic(self):
        async def handler(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            other = "other-sub"
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "r0"}])
            await send(ws, op="SNAPSHOT_END", sid=other, epoch=1, count="0")
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "r1"}])
            await send(ws, op="UPSERT", sid=other, key="noise", epoch=1)
            await send(ws, op="SNAPSHOT_END", sid=sid, epoch=1, count="2")

        session = await self.connect(handler)
        rows = await session.subscribe_sow("target")
        self.assertEqual(rows, [{"key": "r0"}, {"key": "r1"}])

    async def test_missing_snapshot_end_hits_deadline_despite_unrelated_traffic(self):
        hold = asyncio.Event()

        async def handler(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "partial"}])
            index = 0
            while not hold.is_set():
                await send(ws, op="UPSERT", sid="noise", key=str(index))
                index += 1
                await asyncio.sleep(0.02)

        session = await self.connect(handler, timeout=1)
        with self.assertRaises(VoltsTimeoutError) as timed_out:
            await session.subscribe_sow("book")
        error = timed_out.exception
        self.assertEqual(error.code, "TIMEOUT")
        self.assertEqual(error.op, "SNAPSHOT_END")
        self.assertEqual(error.sid, "book")
        self.assertEqual(error.stage, "rows")
        self.assertIsNotNone(error.deadline)
        hold.set()

    async def test_mid_snapshot_disconnect_carries_partial_row_metadata(self):
        async def handler(ws):
            sub = await receive(ws)
            sid = sub["sid"]
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sid, epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sid, epoch=1)
            await send(ws, op="ROWS", sid=sid, epoch=1, rows=[{"key": "A"}, {"key": "B"}])
            await ws.close()

        session = await self.connect(handler)
        with self.assertRaises(VoltsDisconnectError) as disconnected:
            await session.subscribe_sow("book")
        error = disconnected.exception
        self.assertEqual(error.sid, "book")
        self.assertEqual(error.stage, "rows")
        self.assertEqual(error.rows_received, 2)
        self.assertEqual(error.op, "SNAPSHOT_END")

    async def test_mid_command_disconnect_carries_rid_and_stage(self):
        async def handler(ws):
            await receive(ws)
            await ws.close()

        session = await self.connect(handler)
        with self.assertRaises(VoltsDisconnectError) as disconnected:
            await session.publish("K", {"v": 1}, rid="write-9")
        error = disconnected.exception
        self.assertEqual(error.op, "ACK")
        self.assertEqual(error.rid, "write-9")
        self.assertIsNone(error.sid)

    async def test_timeout_and_disconnect_leave_reader_and_tasks_settled(self):
        hold = asyncio.Event()

        async def handler_timeout(ws):
            sub = await receive(ws)
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
            await send(ws, op="SNAPSHOT_BEGIN", sid=sub["sid"], epoch=1)
            await hold.wait()

        session = await self.connect(handler_timeout, timeout=1)
        with self.assertRaises(VoltsTimeoutError):
            await session.subscribe_sow("book")
        hold.set()
        await session.close()
        self.assertTrue(session._reader.done())

        async def handler_disconnect(ws):
            sub = await receive(ws)
            await send(ws, op="ACCEPTED", rid=sub["rid"], sid=sub["sid"], epoch=1)
            await ws.close()

        session = await self.connect(handler_disconnect)
        with self.assertRaises(VoltsDisconnectError):
            await session.subscribe_sow("book")
        await session.close()
        self.assertTrue(session._reader.done())
        self.assertEqual(session._pending, {})
        self.assertEqual(session._snapshots, {})


    def _writable_session(self, ws, *, timeout: float = 0.2) -> VoltsSession:
        session = VoltsSession("ws://127.0.0.1:0/v1/ws", timeout=timeout)
        session._ws = ws
        session._reader = asyncio.create_task(asyncio.sleep(3600))

        async def settle():
            if session._reader is not None:
                session._reader.cancel()
                try:
                    await session._reader
                except asyncio.CancelledError:
                    pass
            if session._ws is not None:
                close = getattr(session._ws, "close", None)
                if close is not None:
                    await close()

        self.addAsyncCleanup(settle)
        return session

    async def test_stalled_send_times_out_for_publish_subscribe_and_sink(self):
        class StallOnSend:
            async def send(self, _data):
                await asyncio.Event().wait()

            async def close(self):
                return

        stall = StallOnSend()
        session = self._writable_session(stall, timeout=0.15)

        with self.assertRaises(VoltsTimeoutError) as timed_out:
            await session.publish("A", {"v": 1}, rid="pub-1")
        error = timed_out.exception
        self.assertEqual(error.code, "TIMEOUT")
        self.assertEqual(error.op, "ACK")
        self.assertEqual(error.rid, "pub-1")
        self.assertEqual(error.stage, "send")
        self.assertEqual(session._pending, {})

        session = self._writable_session(stall, timeout=0.15)
        with self.assertRaises(VoltsTimeoutError) as timed_out:
            await session.subscribe_sow("book", rid="sub-1")
        error = timed_out.exception
        self.assertEqual(error.op, "SNAPSHOT_END")
        self.assertEqual(error.sid, "book")
        self.assertEqual(error.rid, "sub-1")
        self.assertEqual(error.stage, "send")
        self.assertEqual(session._pending, {})
        self.assertEqual(session._snapshots, {})

        session = self._writable_session(stall, timeout=0.15)
        with self.assertRaises(VoltsTimeoutError) as timed_out:
            await session.subscribe_sow_sink("sink", lambda _rows: None, rid="sink-1")
        error = timed_out.exception
        self.assertEqual(error.op, "SNAPSHOT_END")
        self.assertEqual(error.sid, "sink")
        self.assertEqual(error.rid, "sink-1")
        self.assertEqual(error.stage, "send")
        self.assertEqual(session._pending, {})
        self.assertEqual(session._snapshots, {})

    async def test_send_connection_closed_raises_structured_disconnect_and_cleans_routes(self):
        class ClosedOnSend:
            async def send(self, _data):
                raise ConnectionClosed(None, None)

            async def close(self):
                return

        session = self._writable_session(ClosedOnSend())
        with self.assertRaises(VoltsDisconnectError) as disconnected:
            await session.publish("A", {"v": 1}, rid="write-1")
        error = disconnected.exception
        self.assertEqual(error.code, "DISCONNECTED")
        self.assertEqual(error.op, "ACK")
        self.assertEqual(error.rid, "write-1")
        self.assertEqual(error.stage, "send")
        self.assertEqual(error.rows_received, 0)
        self.assertEqual(session._pending, {})

        session = self._writable_session(ClosedOnSend())
        with self.assertRaises(VoltsDisconnectError):
            await session.subscribe_sow_sink("book", lambda _rows: None, rid="sink-2")
        self.assertEqual(session._pending, {})
        self.assertEqual(session._snapshots, {})


class LegacySequentialRecvTest(unittest.TestCase):
    """Pre-fix control: sequential recv misroutes interleaved broker frames."""

    def test_sequential_read_would_complete_on_unrelated_delivery(self):
        frames = [
            {"op": "UPSERT", "sid": "other", "key": "noise"},
            {"op": "ACK", "rid": "write-1", "offset": "3"},
        ]

        def legacy_wait_for_ack(frames_iter):
            for frame in frames_iter:
                return frame
            raise RuntimeError("no frame")

        wrongly = legacy_wait_for_ack(iter(frames))
        self.assertEqual(wrongly["op"], "UPSERT")
        self.assertNotEqual(wrongly.get("rid"), "write-1")

    def test_sequential_snapshot_would_end_on_wrong_sid(self):
        frames = [
            {"op": "SNAPSHOT_END", "sid": "beta", "epoch": 1, "count": "1"},
            {"op": "SNAPSHOT_END", "sid": "alpha", "epoch": 1, "count": "1"},
        ]

        def legacy_wait_snapshot(frames_iter, sid):
            for frame in frames_iter:
                if frame["op"] == "SNAPSHOT_END":
                    return frame
            raise RuntimeError("no end")

        early = legacy_wait_snapshot(iter(frames), "alpha")
        self.assertEqual(early["sid"], "beta")


if __name__ == "__main__":
    unittest.main()
