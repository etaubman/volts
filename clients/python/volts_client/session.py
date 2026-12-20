"""Minimal JSON WebSocket client for flux.json.v1 (R6.3)."""

from __future__ import annotations

import asyncio
import json
from typing import Any, Callable, Optional

import websockets


class VoltsSession:
    def __init__(self, url: str, *, client: str = "python-sdk") -> None:
        self._url = url
        self._client = client
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._session_id: Optional[str] = None

    async def open(self, rid: str = "hello-1") -> dict[str, Any]:
        self._ws = await websockets.connect(
            self._url, subprotocols=["flux.json.v1"]
        )
        await self._ws.send(
            json.dumps(
                {
                    "op": "HELLO",
                    "rid": rid,
                    "versions": [1],
                    "client": self._client,
                    "capabilities": ["snapshot", "progress"],
                }
            )
        )
        msg = json.loads(await self._ws.recv())
        if msg.get("op") != "WELCOME":
            raise RuntimeError(f"expected WELCOME, got {msg}")
        self._session_id = msg.get("sessionId")
        return msg

    async def subscribe_sow(self, sid: str, topic: str = "orders") -> None:
        assert self._ws is not None
        await self._ws.send(
            json.dumps(
                {
                    "op": "SUBSCRIBE",
                    "rid": "sub-1",
                    "sid": sid,
                    "topic": topic,
                    "mode": "snapshot_live",
                }
            )
        )
        while True:
            msg = json.loads(await self._ws.recv())
            if msg.get("op") == "SNAPSHOT_END":
                return

    async def publish(
        self, key: str, data: dict[str, Any], *, rid: str = "pub-1"
    ) -> dict[str, Any]:
        assert self._ws is not None
        await self._ws.send(
            json.dumps(
                {
                    "op": "PUBLISH",
                    "rid": rid,
                    "topic": "orders",
                    "key": key,
                    "data": data,
                }
            )
        )
        return json.loads(await self._ws.recv())

    async def on_data(self, handler: Callable[[dict[str, Any]], None]) -> None:
        assert self._ws is not None
        async for raw in self._ws:
            msg = json.loads(raw)
            if msg.get("op") not in ("ACK", "PONG"):
                handler(msg)

    async def close(self) -> None:
        if self._ws is not None:
            await self._ws.close()
            self._ws = None


async def _demo_main(url: str) -> None:
    sess = VoltsSession(url)
    await sess.open()
    await sess.subscribe_sow("py-s1")
    ack = await sess.publish(
        "PY-1",
        {
            "region": "EMEA",
            "status": "WORKING",
            "filled": "1",
            "desk": "d",
            "currency": "USD",
            "instrument_id": "INS",
            "quantity": 1,
        },
    )
    if ack.get("op") != "ACK":
        raise RuntimeError(ack)
    await sess.close()


def run_live_smoke(url: str) -> None:
    asyncio.run(_demo_main(url))