"""Select the two working orders from a batch of three."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    batch = str(uuid4())
    orders = {"VOD.L": "WORKING", "AIR.PA": "WORKING", "AAPL": "FILLED"}
    async with VoltsSession(url) as session:
        for symbol, status in orders.items():
            await session.publish(f"{batch}-{symbol}", {
                "batch": batch, "symbol": symbol, "status": status,
            })

        # subscribe_sow collects every row batch through SNAPSHOT_END.
        where = f"/batch = '{batch}' AND /status = 'WORKING'"
        rows = await session.subscribe_sow("desk", where=where)
        await session.unsubscribe("desk")
        symbols = sorted(row["data"]["symbol"] for row in rows)
        if symbols != ["AIR.PA", "VOD.L"]:
            raise RuntimeError(f"unexpected working orders: {rows}")
        print("Working orders:", *symbols)


if __name__ == "__main__":
    asyncio.run(main())
