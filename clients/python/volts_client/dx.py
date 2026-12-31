"""Negotiated application reads. Connections own cursors and request IDs."""
from __future__ import annotations

from contextlib import aclosing
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, AsyncIterator, Callable, Generic, TypeVar
from uuid import uuid4

from .session import Frame, VoltsError, VoltsSession

T = TypeVar("T")
READ = "dx_read_v1"
QUERY = "dx_query_v1"
HISTORY = "dx_history_v1"


def fixed_decimal(value: Decimal, precision: int, scale: int) -> str:
    """Convert an exact schema value to canonical text without rounding."""
    if (type(precision) is not int or type(scale) is not int
            or not 0 <= scale <= precision <= 38 or not precision):
        raise ValueError("Invalid decimal bounds")
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("Expected a finite Decimal")
    parts = value.as_tuple()
    if (parts.exponent != -scale or len(parts.digits) > precision
            or value.is_zero() and value.is_signed()):
        raise ValueError("Decimal does not match its precision and scale")
    return format(value, "f")


def _uint(value: Any) -> int:
    if not isinstance(value, str) or not 1 <= len(value) <= 20 or not value.isascii() or not value.isdecimal():
        raise ValueError("Expected unsigned decimal string")
    number = int(value)
    if number >= 2**64 or str(number) != value:
        raise ValueError("Non-canonical uint64")
    return number


@dataclass(frozen=True)
class Position:
    topic: str
    generation: str
    offset: int

    def wire(self) -> Frame:
        _uint(str(self.offset))
        return {"topic": self.topic, "generation": self.generation, "partition": "0", "offset": str(self.offset)}


@dataclass(frozen=True)
class Row(Generic[T]):
    key: str
    version: int
    data: T


@dataclass(frozen=True)
class Read(Generic[T]):
    value: T
    cut: Position


def _document(doc: Frame) -> Frame:
    return doc


class Topic(Generic[T]):
    """A typed handle on a single open session. Supply a validator as decode."""

    def __init__(self, session: VoltsSession, name: str, decode: Callable[[Frame], T]) -> None:
        self.session = session
        self.name = name
        self.decode = decode

    def _cut(self, reply: Frame) -> Position:
        cut = reply["cut"]
        if (cut["topic"] != self.name or cut["partition"] != "0" or not cut["generation"]
                or reply.get("generation", cut["generation"]) != cut["generation"]):
            raise ValueError("Invalid cut")
        return Position(self.name, cut["generation"], _uint(cut["offset"]))

    def _row(self, row: Frame, cut: Position) -> Row[T]:
        version = _uint(row["version"])
        if version > cut.offset or not isinstance(row["data"], dict) or not isinstance(row["key"], str):
            raise ValueError("Invalid row")
        return Row(row["key"], version, self.decode(row["data"]))

    def _item(self, key: str, item: Frame, cut: Position) -> Row[T] | None:
        if item["key"] != key or type(item["found"]) is not bool or item["found"] != ("row" in item):
            raise ValueError("Contradictory lookup")
        if not item["found"]:
            return None
        if item["row"]["key"] != key:
            raise ValueError("Mismatched key")
        return self._row(item["row"], cut)

    async def _send(self, capability: str, op: str, expected: str, **args: Any) -> Frame:
        if not self.session.supports(capability):
            raise VoltsError({"op": "ERROR", "code": "UNSUPPORTED_CAPABILITY"})
        frame = {k: v for k, v in args.items() if v is not None}
        frame.update(op=op, rid=uuid4().hex)
        return await self.session._request(frame, expected)

    async def get(self, key: str, *, min_position: Position | None = None,
                  deadline_ms: int | None = None) -> Read[Row[T] | None]:
        reply = await self._send(READ, "GET", "GET_RESULT", topic=self.name, key=key,
                                 minPosition=min_position.wire() if min_position else None,
                                 deadlineMs=deadline_ms)
        cut = self._cut(reply)
        if min_position and (min_position.topic != self.name or min_position.generation != cut.generation
                             or min_position.offset > cut.offset):
            raise ValueError("Stale position")
        return Read(self._item(key, reply, cut), cut)

    async def get_many(self, keys: list[str]) -> Read[list[Row[T] | None]]:
        if not 1 <= len(keys) <= 256:
            raise ValueError("Expected 1 to 256 keys")
        keys = list(keys)
        reply = await self._send(READ, "GET_MANY", "GET_MANY_RESULT", topic=self.name, keys=keys)
        cut = self._cut(reply)
        return Read([self._item(key, item, cut) for key, item in zip(keys, reply["items"], strict=True)], cut)

    async def count(self, where: Frame | None = None, params: Frame | None = None) -> Read[int]:
        reply = await self._send(READ, "COUNT", "COUNT_RESULT", topic=self.name, filter=where, params=params)
        if reply["exact"] is not True:
            raise ValueError("Expected exact count")
        return Read(_uint(reply["count"]), self._cut(reply))

    async def describe(self) -> Frame:
        reply = await self._send(READ, "DESCRIBE_TOPIC", "TOPIC_DESCRIPTION", topic=self.name)
        self._cut(reply)
        return reply

    async def explain(self, plan: Frame, params: Frame | None = None) -> Frame:
        return await self._send(QUERY, "EXPLAIN_QUERY", "QUERY_EXPLAIN", topic=self.name, plan=plan, params=params)

    async def pages(self, plan: Frame, *, params: Frame | None = None,
                    page_size: int = 128) -> AsyncIterator[Read[list[Row[T]]]]:
        """Use contextlib.aclosing to release a cursor immediately when stopping early."""
        async with aclosing(self._pages(plan, params, page_size, None)) as stream:
            async for page in stream:
                yield page

    async def as_of(self, at: Position, plan: Frame, *, params: Frame | None = None,
                    page_size: int = 128) -> AsyncIterator[Read[list[Row[T]]]]:
        """Reconstruct a retained position. Fails if the broker lacks the prefix."""
        if at.topic != self.name or not at.generation:
            raise ValueError("Wrong topic or generation")
        _uint(str(at.offset))
        async with aclosing(self._pages(plan, params, page_size, at)) as stream:
            async for page in stream:
                yield page

    async def as_of_time(self, generation: str, timestamp_ns: int, plan: Frame, *,
                         params: Frame | None = None, page_size: int = 128) -> AsyncIterator[Read[list[Row[T]]]]:
        """Use a server commit time in nanoseconds. A sampled clock is insufficient."""
        if (not isinstance(generation,str) or not generation or type(timestamp_ns) is not int
                or abs(timestamp_ns) >= 2**64):
            raise ValueError("Invalid historical time")
        async with aclosing(self._pages(plan, params, page_size, None, (generation,timestamp_ns))) as stream:
            async for page in stream:
                yield page

    async def _pages(self, plan: Frame, params: Frame | None, page_size: int,
                     at: Position | None, time_cut: tuple[str,int] | None = None) -> AsyncIterator[Read[list[Row[T]]]]:
        options = {"topic": self.name, "plan": plan, "params": params, "pageSize": page_size}
        if at is not None:
            options["asOf"] = {"generation": at.generation, "offset": str(at.offset)}
        if time_cut is not None:
            options["asOf"] = {"generation": time_cut[0], "timestampNs": str(time_cut[1])}
        past = at is not None or time_cut is not None
        page = await self._send(HISTORY if past else QUERY, "QUERY_AS_OF" if past else "QUERY",
                                "QUERY_PAGE", **options)
        cut = self._cut(page)
        query_id = page["queryId"]
        try:
            while True:
                if past and ((at is not None and at != cut)
                             or (time_cut is not None and time_cut[0] != cut.generation)
                             or _uint(page["resolvedOffset"]) != cut.offset
                             or _uint(page["retentionFloor"]) > cut.offset):
                    raise ValueError("Unexpected historical cut")
                if (page["queryId"] != query_id or self._cut(page) != cut or type(page["done"]) is not bool
                        or page["done"] == ("cursor" in page) or len(page["rows"]) > page_size):
                    raise ValueError("Invalid query page")
                yield Read([self._row(r, cut) for r in page["rows"]], cut)
                if page["done"]:
                    return
                page = await self._send(QUERY, "QUERY_NEXT", "QUERY_PAGE", cursor=page["cursor"])
        finally:
            if not page.get("done"):
                await self._send(QUERY, "QUERY_CANCEL", "ACK", queryId=query_id)
