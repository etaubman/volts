"""Observe a filled order leaving the working set."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"PY-{uuid4()}"
    async with VoltsSession(url) as session:
        await session.publish(key, {"symbol": "VOD.L", "status": "WORKING"})
        where = f"/key = '{key}' AND /status = 'WORKING'"
        rows = await session.subscribe_sow("working", where=where)
        if len(rows) != 1 or rows[0]["key"] != key:
            raise RuntimeError(f"unexpected working set: {rows}")

        # The order still exists on the topic, but it no longer matches.
        ack = await session.publish(key, {"symbol": "VOD.L", "status": "FILLED"})
        async with asyncio.timeout(10):
            while True:
                event = await session.receive()
                if event.get("sid") == "working" and event["op"] != "PROGRESS":
                    break
        if (event["op"], event.get("reason"), event.get("key")) != ("REMOVE", "FILTER_EXIT", key):
            raise RuntimeError(f"expected a filter exit: {event}")
        if event["offset"] != ack["offset"]:
            raise RuntimeError(f"unexpected removal offset: {event}")
        print(key, "left the working set", event["reason"])
        await session.unsubscribe("working")


if __name__ == "__main__":
    asyncio.run(main())
