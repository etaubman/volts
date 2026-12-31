"""Stop one subscription while another keeps receiving updates."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"PY-{uuid4()}"
    async with VoltsSession(url) as session:
        await session.publish(key, {"value": "0"}, topic="sensors")
        for sid in ("panel", "audit"):
            await session.subscribe_sow(sid, "sensors", where=f"/key = '{key}'")

        # unsubscribe waits for its ACK. END comes through the delivery queue.
        await session.unsubscribe("panel")
        async with asyncio.timeout(10):
            while True:
                event = await session.receive()
                if event.get("sid") == "panel" and event["op"] != "PROGRESS":
                    break
            if event["op"] != "END":
                raise RuntimeError(f"expected panel to end: {event}")
            print("Panel closed")

            ack = await session.publish(key, {"value": "25"}, topic="sensors")
            while True:
                event = await session.receive()
                if event.get("sid") and event["op"] != "PROGRESS":
                    break
            if (event.get("sid"), event["op"], event.get("key")) != ("audit", "UPSERT", key):
                raise RuntimeError(f"expected audit update: {event}")
            if event["version"] != ack["offset"] or event["data"]["value"] != "25":
                raise RuntimeError(f"unexpected update: {event}")
            print("Audit received", key, "update", event["data"]["value"])
        await session.unsubscribe("audit")


if __name__ == "__main__":
    asyncio.run(main())
