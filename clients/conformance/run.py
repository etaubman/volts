"""Run shared JSON scenarios through an SDK against private broker processes."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import tempfile
from contextlib import asynccontextmanager, AsyncExitStack

from websockets.asyncio.client import connect

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "clients/fixtures/live.json"


def check(actual, expected, path="frame"):
    """Objects are subsets. Arrays, scalar values and their types are exact."""
    if type(actual) is not type(expected):
        raise AssertionError(f"{path}: {actual!r} expected {expected!r}")
    if isinstance(expected, dict):
        for key, value in expected.items():
            if key not in actual:
                raise AssertionError(f"{path}: missing {key} in {actual}")
            check(actual[key], value, f"{path}.{key}")
    elif isinstance(expected, list):
        for i, (item, value) in enumerate(zip(actual, expected, strict=True)):
            check(item, value, f"{path}[{i}]")
    elif actual != expected:
        raise AssertionError(f"{path}: {actual!r} expected {expected!r}")


@asynccontextmanager
async def process(*args, **kw):
    child = await asyncio.create_subprocess_exec(*args, **kw)
    try:
        yield child
    finally:
        if child.stdin:
            child.stdin.close()
        if child.returncode is None:
            try:
                await asyncio.wait_for(child.wait(), 1 if child.stdin else 0.01)
            except TimeoutError:
                child.kill()
                await child.wait()


@asynccontextmanager
async def broker(case):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VOLTS_")}
    target = Path(env.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    with tempfile.TemporaryDirectory() as directory:
        with socket.socket() as ws, socket.socket() as admin:
            ws.bind(("127.0.0.1", 0))
            admin.bind(("127.0.0.1", 0))
            port, control = ws.getsockname()[1], admin.getsockname()[1]
        args = [target / "debug/volts-broker", "--ws-bind", f"127.0.0.1:{port}",
                "--admin-bind", f"127.0.0.1:{control}"]
        if case.get("wake"):
            args.append("--dx-commit-wake")
        if case.get("auth"):
            auth = Path(directory) / "auth.json"
            auth.write_text(json.dumps({"principals": [{"id": "sdk", "tenant": "test",
                "roles": ["reader", "writer"], "topics": ["orders"], "tokens": ["fixture"]}]}))
            auth.chmod(0o600)
            args.extend(["--auth-file", auth])
        async with process(*args, cwd=directory, env=env, stdout=asyncio.subprocess.DEVNULL) as child:
            while child.returncode is None:
                try:
                    # The admin listener may come up before the client socket.
                    for endpoint in (control, port):
                        _, writer = await asyncio.open_connection("127.0.0.1", endpoint)
                        writer.close()
                        await writer.wait_closed()
                    break
                except ConnectionRefusedError:
                    await asyncio.sleep(.02)
            else:
                raise RuntimeError(f"broker exited {child.returncode}")
            yield f"ws://127.0.0.1:{port}/v1/ws"


async def flood(child, url, count):
    # Stop the owned adapter, including any background reader. A separate
    # publisher fills the loopback buffers and the broker's bounded queue.
    os.kill(child.pid, signal.SIGSTOP)
    try:
        async with connect(url, subprotocols=["flux.json.v1"]) as writer:
            await writer.send(json.dumps(dict(op="HELLO", rid="load", versions=[1], client="load")))
            check(json.loads(await writer.recv()), {"op": "WELCOME"})
            for start in range(0, count, 20):
                entries = [dict(op="PUBLISH", rid=str(i), key=str(i % 5), topic="orders",
                                data={"pad": "x" * 32768, "qty": i})
                           for i in range(start, min(start + 20, count))]
                await writer.send(json.dumps(dict(op="BATCH", rid="load", entries=entries)))
                for rid in [e["rid"] for e in entries] + ["load"]:
                    reply = json.loads(await writer.recv())
                    while reply["op"] == "HEARTBEAT":
                        reply = json.loads(await writer.recv())
                    check(reply, {"op": "ACK", "rid": rid})
    finally:
        os.kill(child.pid, signal.SIGCONT)


async def scenario(command, case):
    async with broker(case) as url, AsyncExitStack() as sessions:
        peers = {}
        for i, step in enumerate(case["steps"], 1):
            name = step.get("peer", "app")
            if "open" in step:
                if name in peers:
                    await peers.pop(name)[0].aclose()
                stack = await sessions.enter_async_context(AsyncExitStack())
                child = await stack.enter_async_context(process(
                    *command, url, step["open"], stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE, limit=2**21))
                peers[name] = (stack, child)
            else:
                child = peers[name][1]
                if "flood" in step:
                    await flood(child, url, step["flood"])
                line = json.dumps(step["send"], separators=(",", ":")) if "send" in step else ""
                child.stdin.write((line + "\n").encode())
                await child.stdin.drain()
            while True:
                raw = await asyncio.wait_for(child.stdout.readline(), 10)
                if not raw:
                    raise RuntimeError(f"adapter closed at step {i}")
                frame = json.loads(raw)
                if frame["op"] != "HEARTBEAT" and not ("flood" in step and frame["op"] == "UPSERT"):
                    break
                child.stdin.write(b"\n")
                await child.stdin.drain()
            check(frame, step["expect"], f"step {i}")
            if "flood" in step:
                position = frame["cursor"].get("0")
                if not isinstance(position, str) or not position.isdecimal():
                    raise AssertionError("missing slow-consumer offset")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    cases = json.loads(FIXTURES.read_text())
    if not cases or not args.command:
        parser.error("expected nonempty fixture set and adapter command")
    passed = 0
    for name, case in cases.items():
        try:
            await asyncio.wait_for(scenario(args.command, case), timeout=90 if "pressure" == name else 30)
        except Exception as error:
            print(f"FAIL {name}: {error!r}", flush=True)
        else:
            passed += 1
            print(f"PASS {name}", flush=True)
    print(f"{passed}/{len(cases)}")
    if passed != len(cases):
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
