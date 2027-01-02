"""Q03-12 matched Chromium and Python views with compositor image evidence."""

import argparse
import asyncio
import base64
from collections import Counter
from contextlib import AsyncExitStack
import hashlib
import io
import json
from pathlib import Path
import platform
import subprocess
import sys
import time

from PIL import Image
from playwright.async_api import async_playwright

from dx_desk_load import (
    BOOKS, CAPS, SYMBOLS, WIDTH, VoltsTestBroker, Workload, check, connect,
    datum, frame, key, principal, send,
)

REQUEST = dict(op="SUBSCRIBE_QUERY", sid="market", rid="view", topic="book0",
               plan=dict(limit=WIDTH, sort=[dict(field="/symbol", dir="asc")]))


def now():
    return time.time_ns() / 1e6


def decode(png):
    with Image.open(io.BytesIO(png)) as image:
        gray = image.convert("L")
        word = sum((gray.getpixel((12 * i + 6, 12)) < 128) << i for i in range(16))
        return word & 255 if word >> 8 == 0xa5 else None


async def capture(session, folder, log, event):
    await session.send("Page.screencastFrameAck", {"sessionId": event["sessionId"]})
    data = base64.b64decode(event["data"])
    seq = decode(data)
    if seq and str(seq) not in log:
        path = folder / f"{seq}.png"
        path.write_bytes(data)
        log[str(seq)] = dict(image=path.name, displayed=event["metadata"]["timestamp"] * 1000)


async def tab(stack, browser, url, token, folder, tasks, images):
    folder.mkdir()
    page = await browser.new_page(viewport=dict(width=540, height=500), device_scale_factor=1)
    await page.set_content('<body style="margin:0"><canvas width="540" height="500"></canvas>')
    session = await page.context.new_cdp_session(page)
    session.on("Page.screencastFrame", lambda event: tasks.append(
        asyncio.create_task(capture(session, folder, images, event))))
    await session.send("Page.startScreencast", {"format": "png", "everyNthFrame": 1})
    stack.push_async_callback(session.send, "Page.stopScreencast")
    await page.evaluate(Path(__file__).with_name("desk_tab.js").read_text(),
                        dict(url=url, token=token, capabilities=CAPS, request=REQUEST))
    return page


async def python_view(ws, ready, entries, count):
    await send(ws, REQUEST)
    rows = {}
    serial = 0
    pending = None
    accepted = await frame(ws, Counter())
    check(accepted["op"] == "ACCEPTED", accepted["op"])
    while len(entries) < count:
        msg = await frame(ws, Counter())
        received = now()
        serial += 1
        check((msg["sid"], msg["epoch"], int(msg["dseq"])) ==
              ("market", accepted["epoch"], serial), "delivery gap")
        op = msg["op"]
        if op == "ROWS":
            for row in msg["rows"]:
                rows[row["data"]["symbol"]] = row["data"]["seq"]
        elif op == "SNAPSHOT_END":
            check(rows == dict.fromkeys(range(WIDTH), 0), "initial image")
            ready.set()
        elif op == "UPSERT":
            data = msg["data"]
            check((data["desk"], msg["rank"], data["symbol"]) == (0, 20, 20)
                  and pending is None, "unexpected update")
            pending = dict(id=data["seq"], receive=received)
        elif op == "QUERY_DIFF_END":
            check(int(msg["cut"]["offset"]) == SYMBOLS + pending["id"], "cut mismatch")
            rows[20] = pending["id"]
            pending["apply"] = now()
            entries.append(pending)
            pending = None
        else:
            check(op in ("SNAPSHOT_BEGIN", "QUERY_DIFF_BEGIN"), op)


def assess(pair, count):
    browser = pair["browser"]
    ids = list(range(1, count + 1))
    problems = []
    for side, events in (("python", pair["python"]), ("browser", browser["events"])):
        if [e["id"] for e in events] != ids:
            problems.append(side + " identity")
        if any(e["receive"] > e["apply"] for e in events):
            problems.append(side + " clock")
    if any(s != "visible" for _, s in browser["visibility"]):
        problems.append("hidden tab")
    for e in browser["events"]:
        image = pair["frames"].get(str(e["id"]))
        if not image or "animationFrame" not in e:
            problems.append(f"missing frame {e['id']}")
        elif not e["apply"] <= e["animationFrame"] <= image["displayed"]:
            problems.append(f"frame clock {e['id']}")
    return problems + browser["errors"]


async def run(load, report, out, users, count):
    async with AsyncExitStack() as stack, asyncio.TaskGroup() as group:
        engine = await stack.enter_async_context(async_playwright())
        browser = await engine.chromium.launch(headless=report["smoke"])
        stack.push_async_callback(browser.close)
        report["chromium"] = browser.version
        tasks = []
        writer = await stack.enter_async_context(connect(
            load.url, load.principals[0]["tokens"][0], load.stats))
        await load.publish("quotes", writer, BOOKS * SYMBOLS, seed=True)
        pages = []
        for i in range(users):
            pair = dict(python=[], frames={})
            report["pairs"].append(pair)
            ws = await stack.enter_async_context(connect(
                load.url, load.principals[1 + 2*i]["tokens"][0], Counter()))
            ready = asyncio.Event()
            group.create_task(python_view(ws, ready, pair["python"], count))
            await ready.wait()
            pages.append(await tab(stack, browser, load.url,
                                   load.principals[2 + 2*i]["tokens"][0],
                                   out / str(i), tasks, pair["frames"]))
        start = time.monotonic()
        for seq in range(1, count + 1):
            await asyncio.sleep(max(0, start + seq * .25 - time.monotonic()))
            report["sent"].append(now())
            await send(writer, dict(op="PUBLISH", rid=str(seq), topic="book0", key=key(20),
                                    data=datum(0, seq, 20, time.perf_counter_ns())))
            ack = await frame(writer, load.stats)
            check(ack["op"] == "ACK" and ack["rid"] == str(seq)
                  and int(ack["offset"]) == SYMBOLS + seq, "publish receipt")
        # Keep capture active for the fixed final display budget.
        await asyncio.sleep(.5)
        for pair, page in zip(report["pairs"], pages, strict=True):
            pair["browser"] = await page.evaluate("window.desk")
        await asyncio.gather(*tasks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    args.output.mkdir()
    binary = args.binary.resolve(strict=True)
    users, count = (1, 4) if args.smoke else (10, 120)
    load = Workload(argparse.Namespace(users=0, seed=5031, market=4), binary)
    load.principals.extend(principal(f"observer{i}", ["book0"]) for i in range(2 * users))
    report = dict(case="Q03-12", smoke=args.smoke, command=sys.argv, host=platform.platform(),
                  revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                  brokerSha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                  sent=[], pairs=[], failures=[])
    async def timed():
        async with asyncio.timeout(180):
            await run(load, report, args.output, users, count)

    try:
        with VoltsTestBroker(binary, principals=load.principals, timeout=30) as broker:
            load.url = broker.endpoint
            asyncio.run(timed())
        for i, pair in enumerate(report["pairs"]):
            report["failures"].extend([i, problem] for problem in assess(pair, count))
    except Exception as exc:
        report["failures"].append(repr(exc))
    report["result"] = "failed" if report["failures"] else ("smoke" if args.smoke else "measured")
    (args.output / "report.json").write_text(json.dumps(report, indent=2))
    print(report["result"], report["failures"][:5])
    return int(bool(report["failures"]))


if __name__ == "__main__":
    raise SystemExit(main())
