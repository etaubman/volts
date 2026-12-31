"""Live cross-language data client smoke on an isolated in-memory broker."""
import argparse
import asyncio
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients" / "python"))
from volts_client import VoltsSession, VoltsError
from volts_client.testkit import VoltsTestBroker


async def exercise(url):
    async with VoltsSession(url, dx=True) as client:
        orders = client.topic("orders")
        for key, qty in (("A", 100), ("B", 200), ("C", 100)):
            receipt = await client.publish(key, {"qty": qty, "state": "WORKING"})
            assert receipt["level"] == "APPLIED"
        first, batch, total = await asyncio.gather(
            orders.get("A"), orders.get_many(["C", "unknown", "C"]), orders.count())
        assert first.value.data["qty"] == 100 and first.value.data["state"] == "WORKING", first
        assert total.value == 3 and first.cut == batch.cut == total.cut
        assert batch.value[0] == batch.value[2] and batch.value[1] is None
        assert (await orders.get("A", min_position=first.cut)).value == first.value
        assert (await orders.describe())["topic"] == "orders"
        plan = {"sort": [{"field": "/qty", "dir": "desc"}]}
        assert (await orders.explain(plan))["strategy"] == "scan"
        pages = [page async for page in orders.pages(plan, page_size=1)]
        assert [p.value[0].key for p in pages] == ["B", "A", "C"]
        assert all(page.cut == first.cut for page in pages)
        async with contextlib.aclosing(orders.as_of(first.cut, plan, page_size=1)) as stream:
            assert (await anext(stream)).value[0].key == "B"
        then = [p async for p in orders.as_of(first.cut, plan, page_size=2)]
        assert [r.key for page in then for r in page.value] == ["B", "A", "C"]
        assert all(p.cut == first.cut for p in then)
        for invalid in (0, -1, 2**64, True, 1.25):
            try:
                await client.publish("A", {}, producer_id="alpha", producer_seq=invalid)
            except ValueError:
                continue
            raise AssertionError(f"Invalid sequence admitted: {invalid}")
        try:
            await orders.get_many([])
        except ValueError:
            pass
        else:
            raise AssertionError("empty batch allowed")
    async with VoltsSession(url) as legacy:
        try:
            await legacy.topic("orders").get("A")
        except VoltsError as error:
            assert error.frame["code"] == "UNSUPPORTED_CAPABILITY"
        else:
            raise AssertionError("unnegotiated read")


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--browser", action="store_true", help="run the live React table in Chromium")
    parser.add_argument("--react", action="store_true", help="exercise React hooks against the owned broker")
    parser.add_argument("--dotnet",action="store_true", help="include compiled C# session")
    parser.add_argument("--go", action="store_true", help="run Go session tests with go on PATH")
    parser.add_argument("--native",action="store_true", help="include compiled C and C++ programs")
    parser.add_argument("--java", action="store_true", help="include compiled Java classes")
    parser.add_argument("--profile", default="debug")
    args = parser.parse_args()
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    binaries = target / args.profile
    suffix = ".exe" if os.name == "nt" else ""
    with VoltsTestBroker(binaries / ("volts-broker" + suffix)) as broker:
        url = broker.endpoint
        asyncio.run(exercise(url))
        print("Python session passed", flush=True)
        cmd = [binaries / ("volts-cli" + suffix), "data", "--url", url, "-"]
        result = subprocess.check_output(cmd, input=json.dumps({"op":"COUNT","topic":"orders"}),
                                         text=True, cwd=ROOT, timeout=15)
        assert json.loads(result)["count"] == "3"
        print("Rust CLI passed", flush=True)
        with VoltsTestBroker(binaries / ("volts-broker" + suffix),journaled=True,transactions=True) as journal:
            subprocess.run(["node", "clients/typescript/dx-live.mjs", url, journal.endpoint], cwd=ROOT,
                           check=True, timeout=40)
        print("TypeScript client passed", flush=True)
        if args.react:
            subprocess.run(["node", "clients/react/test/live.mjs", url],
                           cwd=ROOT, check=True, timeout=20)
        if args.browser:
            subprocess.run(["node","clients/react/test/browser.mjs",url],
                           cwd=ROOT,check=True,timeout=40)
        if args.go:
            env={**os.environ,"VOLTS_DX_LIVE":url}
            subprocess.run(["go","test","-timeout=20s","-count=1","."],cwd=ROOT / "clients" / "go", env=env,check=True,timeout=120)
            print("Go session passed",flush=True)
        if args.dotnet:
            harness = os.environ.get("VOLTS_DX_DOTNET")
            program = Path(harness) if harness else target / "DxLiveTest.dll"
            subprocess.run(["dotnet", program, url], cwd=ROOT, check=True, timeout=12)
            print("C# session passed")
        if args.native:
            for name in ["dx_c", "dx_cpp"]:
                subprocess.run([binaries / (name + suffix),url], cwd=ROOT, check=True, timeout=12)
                print(name, "passed")
        if args.java:
            cp = os.pathsep.join([str(ROOT / "target" / "java" / "*"), str(ROOT / "target" / "java" / "dxclasses")])
            subprocess.run(["java", "-cp", cp, "DxLiveTest", url], check=True, timeout=20)
            print("Java session passed")


if __name__ == "__main__":
    run()
