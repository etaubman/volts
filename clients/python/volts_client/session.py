"""Async JSON WebSocket client for flux.json.v1."""

from __future__ import annotations

import asyncio
import inspect
import json
from dataclasses import dataclass, field
from typing import Any, Callable
from uuid import uuid4

import websockets

Frame = dict[str, Any]

_COMPACT = (",", ":")


def encode_frame(frame: Frame) -> str:
    """Serialize a command frame with compact JSON and UTF-8 text where valid."""
    kwargs: dict[str, Any] = {"allow_nan": False, "separators": _COMPACT}
    text = json.dumps(frame, ensure_ascii=False, **kwargs)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return json.dumps(frame, ensure_ascii=True, **kwargs)
    return text


class VoltsError(RuntimeError):
    """A broker refusal or a terminal subscription frame."""

    def __init__(self, frame: Frame) -> None:
        self.frame = frame
        super().__init__(f"{frame['op']} {frame.get('code', '')}: {frame.get('message', '')}")


class VoltsSessionError(RuntimeError):
    """A local session failure such as a deadline or transport loss."""

    def __init__(self, code: str, reason: str, *, cause: BaseException | None = None) -> None:
        self.code = code
        self.reason = reason
        super().__init__(reason)
        if cause is not None:
            self.__cause__ = cause


class VoltsTimeoutError(VoltsSessionError):
    """A request or snapshot wait exceeded its deadline."""

    def __init__(
        self,
        *,
        op: str | None = None,
        rid: str | None = None,
        sid: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        parts = [p for p in (op, f"rid={rid}" if rid else None, f"sid={sid}" if sid else None) if p]
        label = " ".join(parts) if parts else "reply"
        super().__init__("TIMEOUT", f"timed out waiting for {label}", cause=cause)


class VoltsDisconnectError(VoltsSessionError):
    """The socket closed or the reader failed while work was still pending."""

    def __init__(
        self, reason: str = "Volts session closed", *, cause: BaseException | None = None,
    ) -> None:
        super().__init__("DISCONNECTED", reason, cause=cause)


_REQUEST_REPLY_OPS = frozenset({"WELCOME", "ACK", "PONG"})


@dataclass
class _Snapshot:
    result: asyncio.Future
    started: bool = False
    epoch: int | None = None
    rows: list[Frame] = field(default_factory=list)


@dataclass
class _SnapshotSink:
    result: asyncio.Future
    consume: Callable[[list[Frame]], Any]
    max_staged_bytes: int
    started: bool = False
    epoch: int | None = None
    row_count: int = 0
    consumed_rows: int = 0
    staged_bytes: int = 0
    page_queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    drain: asyncio.Task | None = None
    published: bool = False
    aborted: BaseException | None = None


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
        self._snapshots: dict[str, _Snapshot | _SnapshotSink] = {}
        self._epochs: dict[str, int] = {}
        self._fenced: dict[str, list[Frame]] = {}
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
            if isinstance(error, (ValueError, BufferError, VoltsError, VoltsSessionError)):
                self._failure = error.with_traceback(None)
            else:
                self._failure = VoltsDisconnectError(cause=error)
        finally:
            error = self._failure or VoltsDisconnectError()
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(error)
            for snapshot in self._snapshots.values():
                if not snapshot.result.done():
                    snapshot.result.set_exception(error)
            # Deliver earlier events before surfacing the terminal condition.
            # The reserved queue slot makes shutdown independent of consumers.
            self._events.put_nowait(None)
            if self._ws is not None:
                await self._ws.close()

    def _dispatch(self, msg: Frame) -> None:
        op = msg["op"]
        pending = self._pending.get(msg.get("rid"))
        snapshot = self._snapshots.get(msg.get("sid"))
        if pending and not pending.done():
            if op == "ERROR":
                pending.set_exception(VoltsError(msg))
                return
            if op == "ACCEPTED" and snapshot and snapshot.result is pending:
                # ACCEPTED binds the subscription generation. The waiting
                # coroutine needs all rows, so resolve it only at SNAPSHOT_END.
                snapshot.epoch = msg["epoch"]
                return
            if op in _REQUEST_REPLY_OPS:
                pending.set_result(msg)
            return

        if snapshot and not snapshot.result.done():
            # Delayed rows or terminal frames from a prior use of this sid
            # cannot change or end the new snapshot.
            if snapshot.epoch is not None and msg.get("epoch", snapshot.epoch) != snapshot.epoch:
                return
            if op in ("ERROR", "END", "GAP"):
                self._abort_snapshot(snapshot, VoltsError(msg))
                return
            if snapshot.epoch is not None and msg.get("epoch") == snapshot.epoch:
                if op == "SNAPSHOT_BEGIN":
                    snapshot.started = True
                    return
                if snapshot.started and op == "ROWS":
                    if isinstance(snapshot, _SnapshotSink):
                        self._stage_sink_page(snapshot, msg["rows"])
                    else:
                        snapshot.rows.extend(msg["rows"])
                    return
                if snapshot.started and op == "SNAPSHOT_END":
                    if isinstance(snapshot, _SnapshotSink):
                        self._finish_sink_snapshot(snapshot, msg)
                    else:
                        if int(msg["count"]) != len(snapshot.rows):
                            raise ValueError("incomplete snapshot")
                        self._epochs[msg["sid"]] = snapshot.epoch
                        snapshot.result.set_result(snapshot.rows)
                    return

        snap = self._snapshots.get(msg.get("sid"))
        if isinstance(snap, _SnapshotSink) and not snap.published:
            self._fenced.setdefault(msg["sid"], []).append(msg)
            return

        # A full delivery queue must not block the reader and starve publisher ACKs.
        # Reserve its final slot for the shutdown marker.
        if self._events.qsize() >= self._events.maxsize - 1:
            raise BufferError("live queue full, reconnect and take a fresh snapshot")
        self._events.put_nowait(msg)

    def _abort_snapshot(self, snapshot: _Snapshot | _SnapshotSink, error: BaseException) -> None:
        if isinstance(snapshot, _SnapshotSink):
            snapshot.aborted = error
            snapshot.page_queue.put_nowait(None)
        if not snapshot.result.done():
            snapshot.result.set_exception(error)

    def _estimate_row_bytes(self, rows: list[Frame]) -> int:
        return len(encode_frame({"op": "ROWS", "rows": rows}))

    def _stage_sink_page(self, snapshot: _SnapshotSink, rows: list[Frame]) -> None:
        if snapshot.aborted is not None:
            return
        page_bytes = self._estimate_row_bytes(rows)
        if snapshot.staged_bytes + page_bytes > snapshot.max_staged_bytes:
            self._abort_snapshot(snapshot, BufferError("snapshot staging full, reconnect and retry"))
            return
        snapshot.row_count += len(rows)
        snapshot.staged_bytes += page_bytes
        snapshot.page_queue.put_nowait((rows, page_bytes))

    def _finish_sink_snapshot(self, snapshot: _SnapshotSink, end: Frame) -> None:
        expected = int(end["count"])
        if expected != snapshot.row_count:
            self._abort_snapshot(snapshot, ValueError("incomplete snapshot"))
            return
        if snapshot.consumed_rows > expected:
            self._abort_snapshot(snapshot, ValueError("snapshot over-consumed"))
            return
        snapshot.page_queue.put_nowait(None)

    async def _drain_snapshot_sink(self, snapshot: _SnapshotSink, sid: str) -> None:
        try:
            while snapshot.aborted is None:
                item = await snapshot.page_queue.get()
                if item is None:
                    break
                page, page_bytes = item
                result = snapshot.consume(page)
                if inspect.isawaitable(result):
                    await result
                snapshot.staged_bytes -= page_bytes
                snapshot.consumed_rows += len(page)
            if snapshot.aborted is not None:
                return
            if snapshot.consumed_rows != snapshot.row_count:
                raise ValueError("incomplete snapshot drain")
            self._epochs[sid] = snapshot.epoch
            snapshot.published = True
            for deferred in self._fenced.pop(sid, []):
                if self._events.qsize() >= self._events.maxsize - 1:
                    raise BufferError("live queue full, reconnect and take a fresh snapshot")
                self._events.put_nowait(deferred)
            snapshot.result.set_result(snapshot.consumed_rows)
        except BaseException as error:
            if not snapshot.result.done():
                snapshot.result.set_exception(error)

    def _ensure_open(self) -> None:
        if self._reader is None:
            raise VoltsDisconnectError("Volts session is not open")

    def _ensure_writable(self) -> None:
        if self._reader is None or self._reader.done():
            raise self._failure or VoltsDisconnectError("Volts session is not open")

    async def _request(self, frame: Frame, expected: str) -> Any:
        self._ensure_writable()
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
            try:
                async with asyncio.timeout(self._timeout):
                    await self._ws.send(encode_frame(frame))
                    result = await future
            except TimeoutError as error:
                raise VoltsTimeoutError(
                    op=expected, rid=rid, sid=sid, cause=error,
                ) from error
            if isinstance(result, list):
                return result
            if result["op"] == expected and sid is None:
                return result
            raise RuntimeError(f"expected {expected}, got {result['op']}")
        finally:
            self._pending.pop(rid, None)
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

    async def subscribe_sow_sink(
        self,
        sid: str,
        consume: Callable[[list[Frame]], Any],
        *,
        topic: str = "orders",
        where: str | None = None,
        rid: str | None = None,
        max_staged_bytes: int = 4 * 1024 * 1024,
    ) -> int:
        """Drain snapshot pages through ``consume`` with bounded staging memory.

        The reader never awaits application code. Live deliveries for this
        subscription are fenced until every page is consumed and counts match
        ``SNAPSHOT_END``. Returns the row count on success.
        """
        self._ensure_writable()
        frame = {
            "op": "SUBSCRIBE", "rid": uuid4().hex if rid is None else rid, "sid": sid,
            "topic": topic, "mode": "snapshot_live",
        }
        if where is not None:
            frame["where"] = where
        rid_value = frame["rid"]
        if not rid_value or rid_value in self._pending:
            raise ValueError("request ID must be nonempty and unique")
        if sid in self._snapshots:
            raise ValueError("snapshot already in progress")
        future: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        sink = _SnapshotSink(future, consume, max_staged_bytes)
        self._snapshots[sid] = sink
        self._pending[rid_value] = future
        sink.drain = asyncio.create_task(self._drain_snapshot_sink(sink, sid))
        try:
            try:
                async with asyncio.timeout(self._timeout):
                    await self._ws.send(encode_frame(frame))
                    return await future
            except TimeoutError as error:
                raise VoltsTimeoutError(
                    op="SNAPSHOT_END", rid=rid_value, sid=sid, cause=error,
                ) from error
        finally:
            self._pending.pop(rid_value, None)
            self._snapshots.pop(sid, None)
            self._fenced.pop(sid, None)
            if sink.drain is not None and not sink.drain.done():
                sink.aborted = VoltsDisconnectError("snapshot sink closed")
                sink.page_queue.put_nowait(None)
                await sink.drain

    async def unsubscribe(self, sid: str) -> Frame:
        """Stop a completed snapshot's live feed and return the request ACK.

        The reader routes END through the event queue. The request uses the
        epoch saved by `subscribe_sow` or `subscribe_sow_sink` so it targets that generation.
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
            raise VoltsDisconnectError("Volts session is not open")
        msg = await self._events.get()
        if msg is None:
            self._events.put_nowait(None)
            raise self._failure or VoltsDisconnectError()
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
            except VoltsDisconnectError:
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
