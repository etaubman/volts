#!/usr/bin/env python3
"""Acceptance checks for guide findings V10-V16 and V29. Loopback brokers only."""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BROKER = ROOT / "target/debug/volts-broker"
CLI = ROOT / "target/debug/volts-cli"


def fail(message: str) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(1)


def port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_ready(base: str, proc: subprocess.Popen) -> None:
    for _ in range(100):
        if proc.poll() is not None:
            fail("broker exited before ready")
        try:
            urllib.request.urlopen(base + "/readyz", timeout=1)
            return
        except OSError:
            time.sleep(0.05)
    fail("broker did not become ready")


def http_json(url: str, data=None, method=None):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(url, data=body, method=method or ("POST" if body else "GET"))
    if body is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=3) as response:
        return json.load(response)


class Broker:
    def __init__(self):
        self.ws = port()
        self.admin = port()
        self.base = f"http://127.0.0.1:{self.admin}"
        self.dir = tempfile.TemporaryDirectory()
        self.proc = subprocess.Popen(
            [str(BROKER), "--ws-bind", f"127.0.0.1:{self.ws}", "--admin-bind", f"127.0.0.1:{self.admin}"],
            cwd=self.dir.name,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")},
        )
        wait_ready(self.base, self.proc)

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        self.dir.cleanup()


def ws_exchange(broker: Broker, frames):
    from websockets.sync.client import connect

    replies = []
    with connect(f"ws://127.0.0.1:{broker.ws}/v1/ws", subprotocols=["flux.json.v1"], proxy=None) as sock:
        for frame in frames:
            sock.send(frame if isinstance(frame, str) else json.dumps(frame))
            replies.append(json.loads(sock.recv(timeout=3)))
    return replies


def main() -> None:
    if not BROKER.exists() or not CLI.exists():
        fail("build target/debug/volts-broker and volts-cli first")

    inventory = json.loads((ROOT / "website/data/api-inventory.json").read_text())
    examples = json.loads((ROOT / "website/data/api-examples.json").read_text())
    page = (ROOT / "website/index.html").read_text()
    ids = {item["id"] for item in inventory["items"]}

    hello = examples["examples"]["wire.HELLO"]["snippet"]
    parsed = json.loads(hello)
    if parsed.get("versions") != [1] or "rid" not in parsed:
        fail(f"V10 HELLO is not a valid handshake: {hello}")
    if '{"op":"HELLO","rid":"r1"}' in page:
        fail("V10 stub HELLO is still rendered")

    sql = next(item for item in inventory["items"] if item["name"] == "POST /admin/v1/sql")
    sql_snippet = examples["examples"][sql["id"]]["snippet"]
    if "-X POST" not in sql_snippet or "--data-binary" not in sql_snippet:
        fail(f"V11 SQL example is not a POST with a body: {sql_snippet}")
    stream = next(item for item in inventory["items"] if item.get("path") == "/replication/v1/stream")
    if "curl -fsS http" in examples["examples"][stream["id"]]["snippet"]:
        fail("V11 replica stream is still an ordinary curl GET")

    for name in ("PATCH", "UNSUBSCRIBE", "ROWS", "CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"):
        if f"wire.{name}" not in ids:
            fail(f"V14 missing wire name {name}")
    if "cap.strict_receipt" not in ids:
        fail("V14 missing strict_receipt")
    if inventory["counts"].get("wire-op", 0) == 82:
        fail("V14 still combines the old 82-item wire label")

    if "query.typescript.select" not in ids or "query.typescript.BigInt" in ids:
        fail("V13 Query.select missing or Query.BigInt still present")
    if "typescript.Topic.get" not in ids or "typescript.Query.get" not in ids:
        fail("V13 same-named methods on different owners were collapsed")
    if any(item["name"] in {"catch", "super", "clearTimeout"} for item in inventory["items"]):
        fail("V13 fabricated TypeScript members remain")

    evidence = examples.get("evidence") or {}
    if "compiled" not in evidence or "parsed" not in evidence:
        fail("V15 evidence levels missing")
    if "Parsing JSON or matching a source file is not a behavior check." not in page:
        fail("V15 blanket verification wording remains")

    if "clients/go/session.go" in json.dumps(examples["examples"].get("go.Connect", {})):
        fail("V16 Go still points at a library source file as a runnable program")
    if "#sdks/sdks-negotiated-clients" not in page:
        fail("V16 Go starting page missing")
    if 'href="#binary"' not in page or inventory["counts"].get("binary-codec", 0) < 1:
        fail("V16 binary surface is still empty")

    demo = subprocess.check_output(
        [str(CLI), "--demo", "query", "SELECT desk, currency, SUM(quantity) FROM orders GROUP BY desk, currency"],
        text=True,
    )
    demo_json = json.loads(demo)
    row = demo_json["rows"][0]["values"]
    if demo_json.get("mode") != "demo" or row.get("desk") != "DESK_A" or row.get("currency") != "USD":
        fail(f"V29 demo query dimensions drifted: {demo}")
    if row.get("count") != 100 or row.get("sum_qty") != 4950:
        fail(f"V29 demo totals drifted: {demo}")
    if "SELECT site, currency, SUM(threshold) FROM sensors" in page:
        fail("V29 offline CLI SQL still names site/threshold/sensors")

    broker = Broker()
    try:
        welcome = ws_exchange(broker, [hello])[0]
        if welcome.get("op") != "WELCOME" or welcome.get("version") != 1:
            fail(f"V10 displayed HELLO did not return WELCOME version 1: {welcome}")
        sql_body = {
            "topic": "orders",
            "sql": "SELECT order_key, region, status FROM orders LIMIT 25",
            "explain": False,
        }
        try:
            urllib.request.urlopen(broker.base + "/admin/v1/sql", timeout=3)
            fail("V11 GET /admin/v1/sql unexpectedly succeeded")
        except urllib.error.HTTPError as error:
            if error.code != 405:
                fail(f"V11 GET SQL returned {error.code}, expected 405")
        posted = http_json(broker.base + "/admin/v1/sql", sql_body)
        if "error" in posted:
            fail(f"V11 SQL POST returned error: {posted}")
        ws_exchange(
            broker,
            [
                hello,
                {"op": "PUBLISH", "rid": "p1", "topic": "orders", "key": "P-1048", "data": {"region": "EMEA", "status": "WORKING", "filled": 0}},
            ],
        )
        live_query = subprocess.check_output(
            [str(CLI), "--admin-url", broker.base, "query", "SELECT order_key, region, status FROM orders LIMIT 25"],
            text=True,
        )
        live_json = json.loads(live_query)
        live_row = live_json["sql"]["rows"][0]
        if live_json.get("mode") != "broker" or live_row.get("order_key") != "P-1048":
            fail(f"V29 live query projection drifted: {live_query}")
        for field in ("order_key", "key", "region", "status", "filled"):
            if field not in live_row:
                fail(f"V29 live projection missing {field}: {live_row}")

        legacy = ws_exchange(broker, [{"op": "HELLO", "rid": "legacy", "versions": [1], "client": "legacy"}])[0]
        if "extensions" in legacy:
            fail(f"V14 legacy WELCOME unexpectedly included extensions: {legacy.get('extensions')}")
        opted = ws_exchange(
            broker,
            [{"op": "HELLO", "rid": "dx", "versions": [1], "client": "dx", "capabilities": ["dx_extensions_v1", "dx_read_v1"]}],
        )[0]
        extensions = opted.get("extensions") or {}
        if "dx_read_v1" not in extensions:
            fail(f"V14 opted-in WELCOME missing dx_read_v1: {extensions}")
        if "dx_queue_v1" in extensions:
            fail("V14 queue capability appeared without a declared queue")
    finally:
        broker.close()

    live = subprocess.run(
        [str(CLI), "--admin-url", "http://127.0.0.1:9", "topics"],
        text=True,
        capture_output=True,
    )
    # Connection failure is expected on a closed port; the live-mode contract is documented separately.
    if live.returncode == 0:
        fail("V29 live CLI unexpectedly succeeded against a closed port")

    print("PASS V10 HELLO WELCOME v1")
    print("PASS V11 SQL POST and stream classification")
    print("PASS V13 Query.select and owner-qualified methods")
    print("PASS V14 wire names, strict_receipt, legacy and opted-in subsets")
    print("PASS V15 evidence levels")
    print("PASS V16 Go and binary starting surfaces")
    print("PASS V29 demo desk/currency/count/sum_qty")


if __name__ == "__main__":
    main()
