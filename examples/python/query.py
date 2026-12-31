"""Query sensors with a JSON plan on a negotiated Python session."""

import asyncio
import os

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    async with VoltsSession(url, dx=True) as session:
        ack = await session.publish("S-1048", {"status": "ONLINE", "value": "0"}, topic="sensors")
        if ack["level"] != "APPLIED":
            raise RuntimeError(ack)
        topic = session.topic("sensors")
        plan = {
            "filter": {"v": 1, "op": "eq", "field": "/status", "value": {"type": "string", "value": "ONLINE"}},
            "select": ["/status", "/value"],
            "sort": [{"field": "/value", "dir": "desc"}],
            "limit": 20,
        }
        rows = []
        async for page in topic.pages(plan, page_size=20):
            rows.extend(page.value)
        if not rows:
            raise RuntimeError("expected at least one ONLINE row")
        print("rows", len(rows), "cut", page.cut.offset)


if __name__ == "__main__":
    asyncio.run(main())
