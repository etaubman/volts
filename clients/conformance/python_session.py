import asyncio
import json
import sys

from volts_client import VoltsError, VoltsSession


async def main(url, token):
    session = VoltsSession(url, token=token or None, changefeed=True)
    try:
        print(json.dumps(await session.open()))
        while line := await asyncio.to_thread(sys.stdin.readline):
            try:
                if line.strip():
                    await session.send_frame(json.loads(line))
                frame = await session.receive()
            except VoltsError as error:
                frame = error.frame
            print(json.dumps(frame))
    except VoltsError as error:
        print(json.dumps(error.frame))
    finally:
        await session.close()


asyncio.run(main(*sys.argv[1:]))
