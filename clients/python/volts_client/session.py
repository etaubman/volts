"""Async JSON WebSocket client for flux.json.v1."""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from dataclasses import dataclass, field
from typing import Any, Callable
from uuid import uuid4

import websockets
from websockets.exceptions import ConnectionClosed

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
        stage: str | None = None,
        deadline: float | None = None,
        cause: BaseException | None = None,
    ) -> None:
        self.op = op
        self.rid = rid
        self.sid = sid
        self.stage = stage
        self.deadline = deadline
        parts = [p for p in (
            op, f"rid={rid}" if rid else None, f"sid={sid}" if sid else None,
            f"stage={stage}" if stage else None,
        ) if p]
        label = " ".join(parts) if parts else "reply"
        super().__init__("TIMEOUT", f"timed out waiting for {label}", cause=cause)


class VoltsDisconnectError(VoltsSessionError):
    """The socket closed or the reader failed while work was still pending."""

    def __init__(
        self,
        reason: str = "Volts session closed",
        *,
        op: str | None = None,
        rid: str | None = None,
        sid: str | None = None,
        stage: str | None = None,
        rows_received: int | None = None,
        cause: BaseException | None = None,
    ) -> None:
        self.op = op
        self.rid = rid
        self.sid = sid
        self.stage = stage
        self.rows_received = rows_received
        detail = [p for p in (
            f"op={op}" if op else None,
            f"rid={rid}" if rid else None,
            f"sid={sid}" if sid else None,
            f"stage={stage}" if stage else None,
            f"rows_received={rows_received}" if rows_received is not None else None,
        ) if p]
        message = reason if not detail else f"{reason} ({', '.join(detail)})"
        super().__init__("DISCONNECTED", message, cause=cause)


_REQUEST_REPLY_OPS = frozenset({
    "WELCOME", "ACK", "PONG", "GET_RESULT", "GET_MANY_RESULT", "COUNT_RESULT",
    "TOPIC_DESCRIPTION", "QUERY_PAGE", "QUERY_EXPLAIN", "QUEUE_RESULT",
})


@dataclass
class _PendingRequest:
    future: asyncio.Future
    expected: str
    rid: str
    sid: str | None = None
    deadline: float = 0.0


@dataclass
class _Snapshot:
    result: asyncio.Future
    rid: str | None = None
    started: bool = False
    epoch: int | None = None
    stage: str = "subscribe"
    rows: list[Frame] = field(default_factory=list)


@dataclass
class _SnapshotSink:
    result: asyncio.Future
    consume: Callable[[list[Frame]], Any]
    max_staged_bytes: int
    rid: str | None = None
    started: bool = False
    epoch: int | None = None
    stage: str = "subscribe"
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
        token: str | None = None, dx: bool = False, strict_receipt: bool = False,
        changefeed: bool = False,
    ) -> None:
        self._url = url
        self._client = client
        self._timeout = timeout
        self._token = token
        self._changefeed = changefeed
        self._dx = dx or strict_receipt or changefeed
        self._strict_receipt = strict_receipt
        self._extensions: Frame = {}
        self._ws = None
        self._reader: asyncio.Task | None = None
        self._pending: dict[str, _PendingRequest] = {}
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
        if self._dx:
            hello["capabilities"].extend(["dx_extensions_v1", "dx_read_v1", "dx_query_v1", "dx_history_v1", "dx_index_v1", "dx_queue_v1"])
        if self._changefeed:
            hello["capabilities"].append("dx_changefeed_v1")
        if self._strict_receipt:
            hello["capabilities"].append("strict_receipt")
        if self._token is not None:
            hello["token"] = self._token
        try:
            welcome = await self._request(hello, "WELCOME")
            if welcome.get("version") != 1:
                raise ValueError("expected Volts protocol version 1")
            if self._dx and isinstance(welcome.get("extensions"), dict):
                self._extensions = welcome["extensions"]
            if self._changefeed:
                offer = self._extensions.get("dx_changefeed_v1")
                if (not isinstance(offer, dict) or type(offer.get("version")) is not int
                        or offer["version"] != 1):
                    raise VoltsError({"op": "ERROR", "code": "UNSUPPORTED_CAPABILITY"})
            if self._strict_receipt:
                strict = self._extensions.get("strict_receipt")
                if (not isinstance(strict, dict) or type(strict.get("version")) is not int
                        or strict["version"] != 1 or strict.get("floor") != "DURABLE"):
                    raise VoltsError({"op": "ERROR", "code": "UNSUPPORTED_CAPABILITY"})
            return welcome
        except BaseException:
            await self.close()
            raise

    async def reconnect(self) -> VoltsSession:
        """Replace this connection and negotiate again. Reopen each snapshot explicitly.

        The caller owns the returned open session. Pending writes on this connection
        retain their original outcome, and no request is implicitly repeated.
        """
        await self.close()
        replacement = VoltsSession(
            self._url, client=self._client, token=self._token, timeout=self._timeout,
            dx=self._dx, strict_receipt=self._strict_receipt, changefeed=self._changefeed,
        )
        await replacement.open()
        return replacement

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
            base = self._failure or VoltsDisconnectError()
            cause = base if isinstance(base, BaseException) else None
            for route in self._pending.values():
                if route.future.done():
                    continue
                snap = self._snapshots.get(route.sid) if route.sid else None
                if isinstance(base, VoltsDisconnectError):
                    err: BaseException = self._disconnect_for_route(
                        base, route, snap, cause=base.__cause__,
                    )
                elif isinstance(base, (ValueError, BufferError, VoltsError, VoltsSessionError)):
                    err = base
                else:
                    err = self._disconnect_for_route(
                        base, route, snap, cause=cause if isinstance(cause, BaseException) else None,
                    )
                route.future.set_exception(err)
            for sid, snapshot in self._snapshots.items():
                if snapshot.result.done():
                    continue
                if any(r.sid == sid for r in self._pending.values()):
                    continue
                if isinstance(base, (ValueError, BufferError, VoltsError, VoltsSessionError)):
                    snapshot.result.set_exception(base)
                else:
                    snapshot.result.set_exception(VoltsDisconnectError(
                        str(base),
                        op="SNAPSHOT_END",
                        sid=sid,
                        stage=snapshot.stage,
                        rows_received=self._rows_received(snapshot),
                        cause=cause if isinstance(cause, Exception) else None,
                    ))
            error = base
            # Deliver earlier events before surfacing the terminal condition.
            # The reserved queue slot makes shutdown independent of consumers.
            self._events.put_nowait(None)
            if self._ws is not None:
                await self._ws.close()

    def _operation_deadline(self, timeout: float | None = None) -> float:
        return time.monotonic() + (self._timeout if timeout is None else timeout)

    def _rows_received(self, snapshot: _Snapshot | _SnapshotSink | None) -> int | None:
        if snapshot is None:
            return None
        if isinstance(snapshot, _SnapshotSink):
            return snapshot.row_count
        return len(snapshot.rows)

    def _disconnect_for_route(
        self,
        base: BaseException,
        route: _PendingRequest,
        snapshot: _Snapshot | _SnapshotSink | None,
        *,
        cause: BaseException | None,
    ) -> VoltsDisconnectError:
        reason = str(base)
        if isinstance(base, VoltsDisconnectError):
            return VoltsDisconnectError(
                reason,
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage=snapshot.stage if snapshot is not None else None,
                rows_received=self._rows_received(snapshot),
                cause=cause or base.__cause__,
            )
        return VoltsDisconnectError(
            reason,
            op=route.expected,
            rid=route.rid,
            sid=route.sid,
            stage=snapshot.stage if snapshot is not None else None,
            rows_received=self._rows_received(snapshot),
            cause=base,
        )

    async def _send_frame(self, route: _PendingRequest, frame: Frame) -> None:
        remaining = route.deadline - time.monotonic()
        if remaining <= 0:
            raise VoltsTimeoutError(
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage="send",
                deadline=route.deadline,
            )
        try:
            async with asyncio.timeout(remaining):
                await self._ws.send(encode_frame(frame))
        except TimeoutError as error:
            raise VoltsTimeoutError(
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage="send",
                deadline=route.deadline,
                cause=error,
            ) from error
        except (ConnectionClosed, OSError) as error:
            raise VoltsDisconnectError(
                "Volts session closed during send",
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage="send",
                rows_received=0,
                cause=error,
            ) from error

    async def _await_reply(self, route: _PendingRequest) -> Any:
        remaining = route.deadline - time.monotonic()
        if remaining <= 0:
            snap = self._snapshots.get(route.sid) if route.sid else None
            raise VoltsTimeoutError(
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage=snap.stage if snap is not None else None,
                deadline=route.deadline,
            )
        try:
            async with asyncio.timeout(remaining):
                return await route.future
        except TimeoutError as error:
            snap = self._snapshots.get(route.sid) if route.sid else None
            raise VoltsTimeoutError(
                op=route.expected,
                rid=route.rid,
                sid=route.sid,
                stage=snap.stage if snap is not None else None,
                deadline=route.deadline,
                cause=error,
            ) from error

    def _dispatch(self, msg: Frame) -> None:
        op = msg["op"]
        route = self._pending.get(msg.get("rid"))
        snapshot = self._snapshots.get(msg.get("sid"))
        if route and not route.future.done():
            if op == "ERROR":
                route.future.set_exception(VoltsError(msg))
                return
            if op == "ACCEPTED" and snapshot and snapshot.result is route.future:
                # ACCEPTED binds the subscription generation. The waiting
                # coroutine needs all rows, so resolve it only at SNAPSHOT_END.
                snapshot.epoch = msg["epoch"]
                snapshot.stage = "accepted"
                return
            if op in _REQUEST_REPLY_OPS:
                route.future.set_result(msg)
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
                    snapshot.stage = "snapshot_begin"
                    return
                if snapshot.started and op == "ROWS":
                    snapshot.stage = "rows"
                    if isinstance(snapshot, _SnapshotSink):
                        self._stage_sink_page(snapshot, msg["rows"])
                    else:
                        snapshot.rows.extend(msg["rows"])
                    return
                if snapshot.started and op == "SNAPSHOT_END":
                    snapshot.stage = "snapshot_end"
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
        deadline = self._operation_deadline()
        route = _PendingRequest(future, expected, rid=rid, sid=sid, deadline=deadline)
        if sid is not None:
            if sid in self._snapshots:
                raise ValueError("snapshot already in progress")
            self._snapshots[sid] = _Snapshot(future, rid=rid)
        # Register both routes before yielding to send. A fast peer may finish
        # the whole snapshot before the sending coroutine runs again.
        self._pending[rid] = route
        try:
            await self._send_frame(route, frame)
            result = await self._await_reply(route)
            if isinstance(result, list):
                return result
            if result["op"] == expected and sid is None:
                return result
            raise RuntimeError(f"expected {expected}, got {result['op']}")
        except (VoltsTimeoutError, VoltsDisconnectError) as error:
            if not future.done():
                future.cancel()
            if sid is not None and error.sid is None:
                error.sid = sid
            raise
        finally:
            self._pending.pop(rid, None)
            if sid is not None:
                self._snapshots.pop(sid, None)

    async def subscribe_sow(
        self, sid: str, topic: str = "events", *, where: str | None = None,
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
        topic: str = "events",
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
        deadline = self._operation_deadline()
        sink = _SnapshotSink(future, consume, max_staged_bytes, rid=rid_value)
        route = _PendingRequest(future, "SNAPSHOT_END", rid=rid_value, sid=sid, deadline=deadline)
        self._snapshots[sid] = sink
        self._pending[rid_value] = route
        sink.drain = asyncio.create_task(self._drain_snapshot_sink(sink, sid))
        try:
            await self._send_frame(route, frame)
            return await self._await_reply(route)
        except (VoltsTimeoutError, VoltsDisconnectError) as error:
            if not future.done():
                future.cancel()
            if error.sid is None:
                error.sid = sid
            raise
        finally:
            self._pending.pop(rid_value, None)
            self._snapshots.pop(sid, None)
            self._fenced.pop(sid, None)
            if sink.drain is not None and not sink.drain.done():
                sink.aborted = VoltsDisconnectError(
                    "snapshot sink closed",
                    op="SNAPSHOT_END",
                    rid=rid_value,
                    sid=sid,
                    stage=sink.stage,
                    rows_received=sink.row_count,
                )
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

    def supports(self, capability: str) -> bool:
        """Check only broker-confirmed version 1 entries."""
        entry = self._extensions.get(capability)
        return isinstance(entry, dict) and type(entry.get("version")) is int and entry["version"] == 1

    def queue(self, name: str):
        """Open a declared named work queue on this authenticated session."""
        from .jobs import JobQueue
        return JobQueue(self, name)

    def topic(self, name: str, decode: Callable[[Frame], Any] | None = None):
        """Bind reads and queries to this session and an optional document validator."""
        from .dx import Topic, _document
        return Topic(self, name, decode or _document)

    async def publish(
        self, key: str, data: Frame, *, topic: str = "events", rid: str | None = None,
        producer_id: str | None = None, producer_seq: int | None = None,
    ) -> Frame:
        """Publish a full document and return its matching ACK.

        The ACK includes the commit offset and achieved durability. A live
        event may reach the queue first. A timeout leaves the write outcome
        uncertain. If supplied, `rid` must be nonempty and unique while pending.
        A retry with a new request id must reuse the original producer id,
        sequence and payload. Use a new sequence for each distinct write.
        """
        if (producer_id is None) != (producer_seq is None):
            raise ValueError("Producer identity requires an id and sequence")
        if producer_id is not None:
            if (not isinstance(producer_id, str) or not producer_id or
                    type(producer_seq) is not int or not 1 <= producer_seq < 2**64):
                raise ValueError("Invalid producer id or sequence")
        command = {
            "op": "PUBLISH", "rid": uuid4().hex if rid is None else rid, "topic": topic,
            "key": key, "data": data,
        }
        if producer_id is not None:
            command.update(producerId=producer_id, producerSeq=str(producer_seq))
        if self._strict_receipt:
            command["receipt"] = "DURABLE"
        reply = await self._request(command, "ACK")
        if self._strict_receipt and reply.get("level") == "APPLIED" and reply.get("achieved") != "DURABLE":
            raise VoltsError({**reply, "op": "ERROR", "code": "RECEIPT_UNAVAILABLE", "committed": True})
        return reply

    async def send_frame(self, frame: Frame) -> None:
        """Send a command. Consume replies and deliveries in order with receive().

        Use a dedicated session, unique request IDs and one consumer.
        """
        self._ensure_writable()
        rid = frame.get("rid")
        if not isinstance(rid, str) or not rid or rid in self._pending:
            raise ValueError("expected a unique request ID")
        if self._strict_receipt:
            raise ValueError("use publish() on a strict receipt session")
        if frame.get("op") == "SUBSCRIBE_CHANGES" and not self._changefeed:
            raise VoltsError({"op": "ERROR", "rid": rid, "code": "UNSUPPORTED_CAPABILITY"})
        try:
            async with asyncio.timeout(self._timeout):
                await self._ws.send(encode_frame(frame))
        except TimeoutError as error:
            raise VoltsTimeoutError(op=frame.get("op"), rid=rid, cause=error) from error
        except ConnectionClosed as error:
            raise VoltsDisconnectError(rid=rid, cause=error) from error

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
