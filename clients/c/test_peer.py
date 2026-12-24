"""Run the native ABI and wrapper tests against an isolated, scripted WebSocket."""

import asyncio
import json
import sys

import websockets


async def check(executable):
    finished = asyncio.get_running_loop().create_future()

    async def serve(ws):
        async def receive():
            return json.loads(await ws.recv())

        async def send(**fields):
            await ws.send(json.dumps(fields))

        try:
            hello = await receive()
            assert ws.subprotocol == "flux.json.v1"
            assert hello["op"] == "HELLO" and hello["token"] == "test-token"
            await send(op="WELCOME", rid=hello["rid"], version=1)
            sub = await receive()
            assert sub == dict(op="SUBSCRIBE", rid="s", sid="book", topic="orders",
                               mode="snapshot_live")
            await send(op="ACCEPTED", rid="s", sid="book")
            assert await receive() == dict(sub, rid="f", sid="open", where="/qty > 0")
            await send(op="ACCEPTED", rid="f", sid="open")
            pub = await receive()
            assert pub == dict(op="PUBLISH", rid="p", topic="orders", key='a"b',
                               data={"qty": 25})
            offset = "9007199254740993"
            await send(op="UPSERT", sid="book", key=pub["key"], offset=offset)
            await send(op="ACK", rid="p", offset=offset, level="APPLIED")
            assert await receive() == {"op": "TEST", "rid": "x"}
            await send(op="ERROR", rid="x", code="UNSUPPORTED")
        except Exception as exc:
            finished.set_exception(exc)
        else:
            finished.set_result(None)

    async with websockets.serve(serve, "127.0.0.1", 0, subprotocols=["flux.json.v1"]) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/ws"
        proc = await asyncio.create_subprocess_exec(executable, url)
        try:
            async with asyncio.timeout(15):
                rc = await proc.wait()
                if finished.done():
                    finished.result()
                if rc:
                    raise RuntimeError(f"{executable} returned {rc}")
                await finished
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()


if __name__ == "__main__":
    for program in sys.argv[1:]:
        asyncio.run(check(program))
