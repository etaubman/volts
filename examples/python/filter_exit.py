"""Observe an offline sensor leaving the online set."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"PY-{uuid4()}"
    async with VoltsSession(url) as session:
        await session.publish(key, {"sensor": "sensor-a", "status": "ONLINE"}, topic="sensors")
        where = f"/key = '{key}' AND /status = 'ONLINE'"
        rows = await session.subscribe_sow("online", "sensors", where=where)
        if len(rows) != 1 or rows[0]["key"] != key:
            raise RuntimeError(f"unexpected online set: {rows}")

        # The reading still exists on the topic, but it no longer matches.
        ack = await session.publish(key, {"sensor": "sensor-a", "status": "OFFLINE"}, topic="sensors")
        async with asyncio.timeout(10):
            while True:
                event = await session.receive()
                if event.get("sid") == "online" and event["op"] != "PROGRESS":
                    break
        if (event["op"], event.get("reason"), event.get("key")) != ("REMOVE", "FILTER_EXIT", key):
            raise RuntimeError(f"expected a filter exit: {event}")
        if event["offset"] != ack["offset"]:
            raise RuntimeError(f"unexpected removal offset: {event}")
        print(key, "left the online set", event["reason"])
        await session.unsubscribe("online")


if __name__ == "__main__":
    asyncio.run(main())
