"""Select the two online sensors from a batch of three."""

import asyncio
import os
from uuid import uuid4

from volts_client import VoltsSession


async def main() -> None:
    url = os.getenv("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws")
    batch = str(uuid4())
    sensors = {"sensor-a": "ONLINE", "sensor-d": "ONLINE", "sensor-e": "OFFLINE"}
    async with VoltsSession(url) as session:
        for sensor, status in sensors.items():
            await session.publish(f"{batch}-{sensor}", {
                "batch": batch, "sensor": sensor, "status": status,
            }, topic="sensors")

        # subscribe_sow collects every row batch through SNAPSHOT_END.
        where = f"/batch = '{batch}' AND /status = 'ONLINE'"
        rows = await session.subscribe_sow("site", "sensors", where=where)
        await session.unsubscribe("site")
        symbols = sorted(row["data"]["sensor"] for row in rows)
        if symbols != ["sensor-a", "sensor-d"]:
            raise RuntimeError(f"unexpected online sensors: {rows}")
        print("Online sensors:", *symbols)


if __name__ == "__main__":
    asyncio.run(main())
