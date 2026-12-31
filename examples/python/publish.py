"""Replace a reading at a stable key and compare the two publish receipts."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"sensor-a-{uuid4()}"
    async with VoltsSession(url) as session:
        previous = None
        # Config revisions are integers.
        for revision in (7230, 7235):
            reading = {"sensor": "sensor-a", "revision": revision, "ttl": revision + 2}
            ack = await session.publish(key, reading, topic="config")
            offset = int(ack["offset"])
            if previous is not None and offset <= previous:
                raise RuntimeError(f"reading offset did not advance: {ack}")
            print(key, "revision", revision, "at offset", offset, ack["achieved"])
            previous = offset


if __name__ == "__main__":
    asyncio.run(main())
