#!/usr/bin/env python3
"""Loopback checks for the developer-guide P0 recipes and generated handshake/SQL examples."""
from __future__ import annotations

import json
import os
import signal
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
HELLO = {
    "op": "HELLO",
    "rid": "h1",
    "versions": [1],
    "client": "guide-check",
    "capabilities": ["snapshot", "progress"],
}


def fail(message: str) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(1)


def free_port() -> str:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


class Broker:
    def __init__(self) -> None:
        if not BROKER.exists():
            subprocess.check_call(
                ["cargo", "build", "--locked", "-p", "volts-broker", "--bin", "volts-broker"],
                cwd=ROOT,
            )
        self.ws_port = free_port()
        self.admin_port = free_port()
        self.dir = tempfile.TemporaryDirectory()
        env = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
        self.proc = subprocess.Popen(
            [
                str(BROKER),
                "--ws-bind",
                f"127.0.0.1:{self.ws_port}",
                "--admin-bind",
                f"127.0.0.1:{self.admin_port}",
            ],
            cwd=self.dir.name,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.base = f"http://127.0.0.1:{self.admin_port}"
        for _ in range(100):
            if self.proc.poll() is not None:
                fail("loopback broker exited during startup")
            try:
                self.get("/readyz")
                break
            except OSError:
                time.sleep(0.05)
        else:
            fail("loopback broker did not become ready")
        try:
            from websockets.sync.client import connect
        except ImportError:
            fail("install websockets to run guide recipe checks")
        self.ws = connect(
            f"ws://127.0.0.1:{self.ws_port}/v1/ws",
            subprotocols=["flux.json.v1"],
            proxy=None,
        )

    def close(self) -> None:
        try:
            self.ws.close()
        except Exception:
            pass
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.dir.cleanup()

    def get(self, path: str, data=None):
        req = urllib.request.Request(
            self.base + path,
            data=None if data is None else json.dumps(data).encode(),
            headers={"Content-Type": "application/json"},
            method="GET" if data is None else "POST",
        )
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=3) as resp:
            return json.load(resp)

    def send(self, cmd, stop=("ERROR", "ACK", "WELCOME")):
        self.ws.send(cmd if isinstance(cmd, str) else json.dumps(cmd))
        out = []
        for _ in range(40):
            raw = json.loads(self.ws.recv(timeout=3))
            if raw.get("op") == "HEARTBEAT":
                continue
            out.append(raw)
            if raw.get("op") in stop:
                break
        return out


def static_checks() -> None:
    html = (ROOT / "website/index.html").read_text()
    full = (ROOT / "website/llms-full.txt").read_text()
    examples = json.loads((ROOT / "website/data/api-examples.json").read_text())
    hello = json.loads(examples["examples"]["wire.HELLO"]["snippet"])
    if hello.get("versions") != [1]:
        fail("generated HELLO is missing versions:[1]")
    sql = examples["examples"]["http.POST._admin_v1_sql"]["snippet"]
    if "-X POST" not in sql or "/admin/v1/sql" not in sql:
        fail("generated SQL example is not a POST")
    for text, label in ((html, "index.html"), (full, "llms-full.txt")):
        if "td.sensors</code>, <code>td.executions" in text or "td.sensors, td.executions" in text:
            fail(f"{label} still names td.sensors as a protected topic")
        if "replication/fence" in text and "replication/promote" in text:
            # The short use-case recipe must stay read-only.
            if "9101/admin/v1/replication/fence" in text and "9101/admin/v1/replication/promote" in text:
                fail(f"{label} still chains fence and promote on the short recipe")
        if '"sort":[{"field":"/sensor"' in text or '"sort": [{"field":"/sensor"' in text:
            fail(f"{label} still documents viewport sort arrays")
        if "data.sensorId" in text and "Publish a document" in text:
            # The publishing contract must not claim sensorId is injected.
            if "Delivered <code>data.sensorId</code> is set from the key" in text:
                fail(f"{label} still claims data.sensorId is set from the key")
    if "td.orders" not in html or "orderBy" not in html:
        fail("guide is missing protected-topic or orderBy corrections")
    print("PASS static guide checks")


def handshake_and_sql(broker: Broker) -> None:
    examples = json.loads((ROOT / "website/data/api-examples.json").read_text())
    welcome = broker.send(examples["examples"]["wire.HELLO"]["snippet"])
    if welcome[0].get("op") != "WELCOME" or welcome[0].get("version") != 1:
        fail(f"generated HELLO failed: {welcome}")
    print("PASS generated HELLO")
    broker.send(
        {
            "op": "PUBLISH",
            "rid": "p1",
            "topic": "sensors",
            "key": "LAB-1",
            "data": {"status": "ONLINE", "desk": "LON", "quantity": 1000},
        }
    )
    result = broker.get(
        "/admin/v1/sql",
        {
            "topic": "sensors",
            "sql": "SELECT order_key, region, status FROM sensors WHERE /status = 'ONLINE' LIMIT 25",
            "explain": False,
        },
    )
    if result.get("error") or result.get("rowCount") != 1 or "region" not in result["rows"][0]:
        fail(f"SQL POST failed: {result}")
    try:
        broker.get("/admin/v1/sql")
        fail("SQL GET unexpectedly succeeded")
    except urllib.error.HTTPError as err:
        if err.code != 405:
            fail(f"SQL GET returned {err.code}, expected 405")
    print("PASS SQL POST and projected fields")


def document_and_patch(broker: Broker) -> None:
    broker.send(HELLO)
    ack = broker.send(
        {
            "op": "PUBLISH",
            "rid": "p1",
            "topic": "sensors",
            "key": "S-1048",
            "data": {
                "sensor": "sensor-a",
                "site": "hall-a",
                "status": "ONLINE",
                "threshold": 120000,
                "value": 0,
            },
        }
    )
    if ack[-1].get("offset") != "1":
        fail(f"seed publish failed: {ack}")
    rows = broker.send(
        {
            "op": "SUBSCRIBE",
            "rid": "s1",
            "sid": "sensor-check",
            "topic": "sensors",
            "mode": "snapshot_live",
            "where": "/key = 'S-1048'",
            "slowClient": "disconnect",
        },
        ("SNAPSHOT_END", "ERROR"),
    )
    data = next(m for m in rows if m["op"] == "ROWS")["rows"][0]["data"]
    if data.get("orderId") != "S-1048" or data.get("region") != "EMEA" or data.get("filled") != "0":
        fail(f"document contract mismatch: {data}")
    if data.get("value") != 0 or "sensorId" in data:
        fail(f"extension typing mismatch: {data}")
    sow = broker.get("/admin/v1/sow?topic=sensors")
    if "value" in sow["rows"][0] or sow["rows"][0].get("filled") is not None:
        fail(f"admin SOW projection mismatch: {sow}")
    print("PASS document contract and admin projection")

    broker.send(
        {
            "op": "PUBLISH",
            "rid": "seed-order",
            "topic": "orders",
            "key": "P-1048",
            "data": {"filled": 54000},
        }
    )
    bad = broker.send(
        {
            "op": "PATCH",
            "rid": "bad",
            "topic": "sensors",
            "key": "S-1048",
            "baseVersion": "1",
            "ops": [{"kind": "INCREMENT", "field": "/value", "delta": 6000}],
        }
    )
    if bad[-1].get("code") != "BAD_SCHEMA":
        fail(f"INCREMENT /value should fail: {bad}")
    good = broker.send(
        {
            "op": "PATCH",
            "rid": "inc",
            "topic": "orders",
            "key": "P-1048",
            "baseVersion": "1",
            "ops": [{"kind": "INCREMENT", "field": "/filled", "delta": 6000}],
        }
    )
    if good[-1].get("level") != "APPLIED":
        fail(f"INCREMENT /filled failed: {good}")
    filled = broker.get("/admin/v1/sow?topic=orders")["rows"][0]["filled"]
    if int(filled) != 60000:
        fail(f"filled after increment is {filled}")
    print("PASS patch schema")


def viewport(broker: Broker) -> None:
    broker.send(HELLO)
    for key, sensor in (("A", "beta"), ("B", "gamma"), ("C", "alpha")):
        broker.send(
            {
                "op": "PUBLISH",
                "topic": "sensors",
                "key": key,
                "rid": "p" + key,
                "data": {"sensor": sensor, "status": "ONLINE"},
            }
        )
    ignored = broker.send(
        {
            "op": "SUBSCRIBE_VIEWPORT",
            "rid": "vp-old",
            "subId": "legacy",
            "topic": "sensors",
            "where": "/status = 'ONLINE'",
            "sort": [{"field": "/sensor", "dir": "asc"}],
            "offset": 0,
            "limit": 50,
        },
        ("VIEWPORT_END", "ERROR"),
    )
    if ignored[-1].get("op") != "VIEWPORT_END":
        fail(f"legacy sort request was not accepted: {ignored}")
    events = broker.send(
        {
            "op": "SUBSCRIBE_VIEWPORT",
            "rid": "vp-1",
            "subId": "fixed",
            "topic": "sensors",
            "where": "/status = 'ONLINE'",
            "orderBy": {"field": "/sensor", "direction": "asc"},
            "offset": 0,
            "limit": 50,
        },
        ("VIEWPORT_END", "ERROR"),
    )
    keys = [row["key"] for row in events[-2]["rows"]]
    if keys != ["C", "A", "B"]:
        fail(f"viewport orderBy returned {keys}")
    desc = broker.send(
        {
            "op": "SUBSCRIBE_VIEWPORT",
            "rid": "vp-d",
            "subId": "desc",
            "topic": "sensors",
            "where": "/status = 'ONLINE'",
            "orderBy": {"field": "/sensor", "direction": "desc"},
            "offset": 0,
            "limit": 50,
        },
        ("VIEWPORT_END", "ERROR"),
    )
    desc_keys = [row["key"] for row in desc[-2]["rows"]]
    if desc_keys != ["B", "A", "C"]:
        fail(f"descending viewport returned {desc_keys}")
    moved = broker.send(
        {"op": "MOVE_VIEWPORT", "rid": "vp-2", "subId": "fixed", "offset": 1, "limit": 2},
        ("VIEWPORT_DELTA", "ERROR"),
    )
    if moved[-1].get("op") != "VIEWPORT_DELTA":
        fail(f"MOVE_VIEWPORT failed: {moved}")
    print("PASS viewport orderBy, descending order, and move")


def views(broker: Broker) -> None:
    broker.send(HELLO)
    frames = [
        {
            "op": "PUBLISH",
            "rid": "s1",
            "topic": "securities",
            "key": "INS-42",
            "data": {"symbol": "sensor-a", "price": 7250},
        },
        {
            "op": "PUBLISH",
            "rid": "p1",
            "topic": "sensors",
            "key": "LAB-1",
            "data": {
                "desk": "LON",
                "currency": "GBP",
                "instrument_id": "INS-42",
                "quantity": 1000,
                "value": "200",
                "status": "ONLINE",
            },
        },
        {
            "op": "PUBLISH",
            "rid": "p2",
            "topic": "sensors",
            "key": "LAB-2",
            "data": {
                "desk": "LON",
                "currency": "GBP",
                "instrument_id": "INS-42",
                "quantity": 3000,
                "value": "0",
                "status": "ONLINE",
            },
        },
        {
            "op": "PUBLISH",
            "rid": "p3",
            "topic": "sensors",
            "key": "LAB-1",
            "data": {
                "desk": "LON",
                "currency": "GBP",
                "instrument_id": "INS-42",
                "quantity": 1500,
                "value": "200",
                "status": "ONLINE",
            },
        },
    ]
    for index, frame in enumerate(frames):
        ack = broker.send(frame)
        if ack[-1].get("level") != "APPLIED":
            fail(f"view seed failed: {ack}")
        if index >= 2:
            view = broker.get("/admin/v1/views?topic=sensors")
            group = view["grouped"][0]
            expected = ("LON", 2, 4000 if index == 2 else 4500, 2000 if index == 2 else 2250)
            got = (group["desk"], group["count"], group["sumQty"], group["avgQty"])
            if got != expected:
                fail(f"grouped view mismatch after frame {index}: {group}")
            if len(view["joined"]) != 2 or any(
                (row["securitySymbol"], row["securityPrice"]) != ("sensor-a", 7250) for row in view["joined"]
            ):
                fail(f"joined view mismatch: {view['joined']}")
    grouped = broker.send(
        {
            "op": "SUBSCRIBE",
            "rid": "g1",
            "sid": "view:grouped-lab",
            "topic": "sensors",
            "mode": "snapshot_live",
        },
        ("SNAPSHOT_END", "ERROR"),
    )
    if grouped[-1].get("op") != "SNAPSHOT_END":
        fail(f"grouped subscription failed: {grouped}")
    print("PASS grouped and joined views")


def protected_topics(broker: Broker) -> None:
    broker.send(HELLO)
    for topic in ("td.orders", "td.executions", "td.control", "td.control_ack"):
        result = broker.send(
            {
                "op": "SUBSCRIBE",
                "sid": topic,
                "rid": topic,
                "topic": topic,
                "mode": "snapshot_live",
                "slowClient": "drop_newest",
            },
            ("SNAPSHOT_END", "ERROR"),
        )
        if result[-1].get("code") != "BAD_SCHEMA":
            fail(f"{topic} accepted drop_newest: {result}")
        ok = broker.send(
            {
                "op": "SUBSCRIBE",
                "sid": topic + "-d",
                "rid": topic + "-d",
                "topic": topic,
                "mode": "snapshot_live",
                "slowClient": "disconnect",
            },
            ("SNAPSHOT_END", "ERROR"),
        )
        if ok[-1].get("op") != "SNAPSHOT_END":
            fail(f"{topic} rejected disconnect: {ok}")
    ordinary = broker.send(
        {
            "op": "SUBSCRIBE",
            "sid": "td.sensors",
            "rid": "td.sensors",
            "topic": "td.sensors",
            "mode": "snapshot_live",
            "slowClient": "drop_newest",
        },
        ("SNAPSHOT_END", "ERROR"),
    )
    if ordinary[-1].get("op") != "SNAPSHOT_END":
        fail(f"td.sensors should accept drop_newest: {ordinary}")
    print("PASS protected topic policy")


def main() -> None:
    static_checks()
    broker = Broker()
    try:
        handshake_and_sql(broker)
    finally:
        broker.close()
    for fn in (document_and_patch, viewport, views, protected_topics):
        broker = Broker()
        try:
            fn(broker)
        finally:
            broker.close()


if __name__ == "__main__":
    main()
