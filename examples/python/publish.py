"""Replace a quote at a stable key and compare the two publish receipts."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    key = f"VOD.L-{uuid4()}"
    async with VoltsSession(url) as session:
        previous = None
        # Prices are integers in hundredths of a penny.
        for bid in (7230, 7235):
            quote = {"symbol": "VOD.L", "bid": bid, "ask": bid + 2}
            ack = await session.publish(key, quote, topic="quotes")
            offset = int(ack["offset"])
            if previous is not None and offset <= previous:
                raise RuntimeError(f"quote offset did not advance: {ack}")
            print(key, "bid", bid, "at offset", offset, ack["achieved"])
            previous = offset


if __name__ == "__main__":
    asyncio.run(main())
