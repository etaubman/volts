"""Async JSON WebSocket client for flux.json.v1."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any, Callable
from uuid import uuid4

import websockets

Frame = dict[str, Any]


class VoltsError(RuntimeError):
    """A broker refusal or a terminal subscription frame."""

    def __init__(self, frame: Frame) -> None:
        self.frame = frame
        super().__init__(f"{frame['op']} {frame.get('code', '')}: {frame.get('message', '')}")


@dataclass
class _Snapshot:
    result: asyncio.Future
    started: bool = False
    epoch: int | None = None
    rows: list[Frame] = field(default_factory=list)


class VoltsSession:
    """An asynchronous Volts session for one connection on one event loop.

    Prefer `async with VoltsSession(url) as session`. A background reader
    routes concurrent commands by request ID and snapshots by subscription ID.
    Use one consumer for live deliveries across all subscriptions.

    The timeout applies to opening and to each request. Bound live reads
    separately with `asyncio.timeout`. Use a secure WebSocket for credentials.
    """

    def __init__(
        self, url: str, *, client: str = "python-sdk", timeout: float = 10,
        token: str | None = None,
    ) -> None:
        self._url = url
        self._client = client
        self._timeout = timeout
        self._token = token
        self._ws = None
        self._reader: asyncio.Task | None = None
        self._pending: dict[str, asyncio.Future] = {}
        self._snapshots: dict[str, _Snapshot] = {}
        self._epochs: dict[str, int] = {}
        self._events: asyncio.Queue[Frame | None] = asyncio.Queue(maxsize=1025)
        self._failure: Exception | None = None

    async def __aenter__(self) -> VoltsSession:
        await self.open()
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def open(self, rid: str = "hello-1") -> Frame:
        """Open the socket and return the v1 WELCOME with negotiated limits.

        Create a new session for each connection, including after a disconnect.
        """
        if self._reader is not None:
            raise RuntimeError("create a new VoltsSession for each connection")
        self._ws = await websockets.connect(
            self._url, subprotocols=["flux.json.v1"],
            open_timeout=self._timeout, close_timeout=self._timeout,
        )
        self._reader = asyncio.create_task(self._read_frames())
        hello = {
            "op": "HELLO", "rid": rid, "versions": [1], "client": self._client,
            "capabilities": ["snapshot", "progress"],
        }
        if self._token is not None:
            hello["token"] = self._token
        try:
            welcome = await self._request(hello, "WELCOME")
            if welcome.get("version") != 1:
                raise ValueError("expected Volts protocol version 1")
            return welcome
        except BaseException:
            await self.close()
            raise

    async def _read_frames(self) -> None:
        try:
            async for raw in self._ws:
                msg = json.loads(raw)
                if not isinstance(msg, dict) or not isinstance(msg.get("op"), str) or not msg["op"]:
                    raise ValueError("invalid Volts frame")
                self._dispatch(msg)
        except Exception as error:
            # Keep the live reader coroutine out of exceptions sent across tasks.
            self._failure = error.with_traceback(None)
        finally:
            error = self._failure or ConnectionError("Volts session closed")
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(error)
            # Deliver earlier events before surfacing the terminal condition.
            # The reserved queue slot makes shutdown independent of consumers.
            self._events.put_nowait(None)
            await self._ws.close()

    def _dispatch(self, msg: Frame) -> None:
        op = msg["op"]
        pending = self._pending.get(msg.get("rid"))
        snapshot = self._snapshots.get(msg.get("sid"))
        if pending and not pending.done():
            if op == "ERROR":
                pending.set_exception(VoltsError(msg))
            elif op == "ACCEPTED" and snapshot and snapshot.result is pending:
                # ACCEPTED binds the subscription generation. The waiting
                # coroutine needs all rows, so resolve it only at SNAPSHOT_END.
                snapshot.epoch = msg["epoch"]
            else:
                pending.set_result(msg)
            return

        if snapshot and not snapshot.result.done():
            # Delayed rows or terminal frames from a prior use of this sid
            # cannot change or end the new snapshot.
            if snapshot.epoch is not None and msg.get("epoch", snapshot.epoch) != snapshot.epoch:
                return
            if op in ("ERROR", "END", "GAP"):
                snapshot.result.set_exception(VoltsError(msg))
                return
            if snapshot.epoch is not None and msg.get("epoch") == snapshot.epoch:
                if op == "SNAPSHOT_BEGIN":
                    snapshot.started = True
                    return
                if snapshot.started and op == "ROWS":
                    snapshot.rows.extend(msg["rows"])
                    return
                if snapshot.started and op == "SNAPSHOT_END":
                    if int(msg["count"]) != len(snapshot.rows):
                        raise ValueError("incomplete snapshot")
                    self._epochs[msg["sid"]] = snapshot.epoch
                    snapshot.result.set_result(snapshot.rows)
                    return

        # A full delivery queue must not block the reader and starve publisher ACKs.
        # Reserve its final slot for the shutdown marker.
        if self._events.qsize() >= self._events.maxsize - 1:
            raise BufferError("live queue full, reconnect and take a fresh snapshot")
        self._events.put_nowait(msg)

    async def _request(self, frame: Frame, expected: str) -> Any:
        if self._reader is None or self._reader.done():
            raise self._failure or ConnectionError("Volts session is not open")
        rid = frame["rid"]
        if not rid or rid in self._pending:
            raise ValueError("request ID must be nonempty and unique")
        future = asyncio.get_running_loop().create_future()
        sid = frame["sid"] if frame["op"] == "SUBSCRIBE" else None
        if sid is not None:
            if sid in self._snapshots:
                raise ValueError("snapshot already in progress")
            self._snapshots[sid] = _Snapshot(future)
        # Register both routes before yielding to send. A fast peer may finish
        # the whole snapshot before the sending coroutine runs again.
        self._pending[rid] = future
        try:
            async with asyncio.timeout(self._timeout):
                await self._ws.send(json.dumps(frame, allow_nan=False))
                result = await future
            if isinstance(result, list):
                return result
            if result["op"] == expected and sid is None:
                return result
            raise RuntimeError(f"expected {expected}, got {result['op']}")
        finally:
            self._pending.pop(rid)
            self._snapshots.pop(sid, None)

    async def subscribe_sow(
        self, sid: str, topic: str = "orders", *, where: str | None = None,
        rid: str | None = None,
    ) -> list[Frame]:
        """Collect matching rows in memory and leave the subscription live.

        Use a distinct `sid` for each active subscription. Return the row list
        at SNAPSHOT_END, including an empty list if no rows match. Live changes
        can already be queued when this call returns. Read them with `receive`.
        """
        frame = {
            "op": "SUBSCRIBE", "rid": uuid4().hex if rid is None else rid, "sid": sid,
            "topic": topic, "mode": "snapshot_live",
        }
        if where is not None:
            frame["where"] = where
        return await self._request(frame, "SNAPSHOT_END")

    async def unsubscribe(self, sid: str) -> Frame:
        """Stop a completed snapshot's live feed and return the request ACK.

        The reader routes END through the event queue. The request uses the
        epoch saved by `subscribe_sow` so it targets that subscription generation.
        """
        if sid not in self._epochs:
            raise ValueError("unknown subscription")
        ack = await self._request({
            "op": "UNSUBSCRIBE", "rid": uuid4().hex, "sid": sid,
            "epoch": self._epochs[sid],
        }, "ACK")
        del self._epochs[sid]
        return ack

    async def publish(
        self, key: str, data: Frame, *, topic: str = "orders", rid: str | None = None,
    ) -> Frame:
        """Publish a full document and return its matching ACK.

        The ACK includes the commit offset and achieved durability. A live
        event may reach the queue first. A timeout leaves the write outcome
        uncertain. If supplied, `rid` must be nonempty and unique while pending.
        """
        return await self._request({
            "op": "PUBLISH", "rid": uuid4().hex if rid is None else rid, "topic": topic,
            "key": key, "data": data,
        }, "ACK")

    async def receive(self) -> Frame:
        """Read the oldest unsolicited frame across all subscriptions.

        Route by `sid` and `op`. If the 1,024-event queue overflows, the reader
        closes the socket. After draining earlier frames this method raises
        `BufferError`. Reconnect and take a fresh snapshot to restore the view.
        """
        if self._reader is None:
            raise ConnectionError("Volts session is not open")
        msg = await self._events.get()
        if msg is None:
            self._events.put_nowait(None)
            raise self._failure or ConnectionError("Volts session closed")
        if msg["op"] == "ERROR":
            raise VoltsError(msg)
        return msg

    async def on_data(self, handler: Callable[[Frame], None]) -> None:
        """Consume events with a synchronous callback, skipping ACK and PONG.

        This shares the queue used by `receive`. Keep callbacks brief so the
        reader can make progress. Handler exceptions propagate to the caller.
        """
        while True:
            try:
                msg = await self.receive()
            except ConnectionError:
                if self._reader is None or self._failure is not None:
                    raise
                return
            if msg["op"] not in ("ACK", "PONG"):
                handler(msg)

    async def close(self) -> None:
        """Close the socket and wait for the reader to settle pending requests."""
        if self._ws is not None:
            await self._ws.close()
        if self._reader is not None:
            await self._reader


def run_live_smoke(url: str) -> None:
    """Run the optional broker check used by test_conformance.py."""
    async def smoke() -> None:
        key = f"PY-{uuid4()}"
        async with VoltsSession(url) as session:
            await session.subscribe_sow(f"py-{key}", where=f"/key = '{key}'")
            ack = await session.publish(key, {"region": "EMEA", "status": "WORKING"})
            async with asyncio.timeout(10):
                while True:
                    msg = await session.receive()
                    if msg.get("op") == "UPSERT" and msg.get("key") == key:
                        if msg.get("version") != ack["offset"]:
                            raise RuntimeError("write offset differs from live version")
                        return

    asyncio.run(smoke())
