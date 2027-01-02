"""Run against a disposable broker with an empty orders topic."""
import asyncio
import sys

from volts_client import VoltsSession


async def main(url):
    async with VoltsSession(url, changefeed=True) as session:
        ack = await session.publish("A", {"qty": 1}, topic="orders")
        print("Applied at", ack["offset"])
        await session.send_frame({"op": "SUBSCRIBE_CHANGES", "rid": "feed",
                                  "sid": "desk", "topic": "orders"})
        async with asyncio.timeout(5):
            while (await session.receive()).get("rid") != "feed":
                pass
            await session.publish("B", {"qty": 2}, topic="orders")
            while (event := await session.receive())["op"] != "CHANGE":
                pass
            print(event["key"], event["offset"])


asyncio.run(main(sys.argv[1]))
