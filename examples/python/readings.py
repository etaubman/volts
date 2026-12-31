"""Observe a seeded reading in a snapshot and its next update in the live feed."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"PY-{uuid4()}"
    sid = f"online-{key}"
    reading = {"sensor": "sensor-a", "site": "hall-a", "status": "ONLINE", "value": "0"}

    async with VoltsSession(url) as session:
        seed = await session.publish(key, reading, topic="sensors")
        if seed["level"] != "APPLIED":
            raise RuntimeError(seed)
        rows = await session.subscribe_sow(sid, "sensors", where=f"/key = '{key}'")
        if len(rows) != 1 or rows[0]["key"] != key or rows[0]["version"] != seed["offset"]:
            raise RuntimeError(f"unexpected snapshot: {rows}")
        print("Snapshot", key, rows[0]["data"]["value"])

        ack = await session.publish(key, {**reading, "value": "25"}, topic="sensors")
        if ack["level"] != "APPLIED":
            raise RuntimeError(ack)
        async with asyncio.timeout(10):
            while True:
                event = await session.receive()
                if event.get("sid") != sid:
                    continue
                if event["op"] in ("END", "GAP"):
                    raise RuntimeError(event)
                if event["op"] == "UPSERT" and event.get("key") == key:
                    break
        if event["version"] != ack["offset"] or str(event["data"]["value"]) != "25":
            raise RuntimeError(f"unexpected delivery: {event}")
        print("Live", key, "update", event["data"]["value"], "ACK", ack["offset"])
        await session.unsubscribe(sid)


if __name__ == "__main__":
    asyncio.run(main())
