#!/usr/bin/env python3
"""P01-A03. Exercise unsupported requests on an isolated native owner."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from websockets.sync.client import connect

from native_bench import reserve_port, stats
from native_recovery import (DOCUMENT, LAYOUT, MANIFEST, OPEN, PROTO, ROOT, broker, check, frame,
                             inventory, json_snapshot, peer, publish, receive, request)

CAPS = ["dx_extensions_v1", "dx_read_v1", "dx_query_v1", "dx_history_v1", "dx_txn_v1",
        "dx_live_query_v1", "dx_changefeed_v1", "dx_aggregate_v1", "dx_join_v1", "dx_window_v1",
        "dx_queue_v1", "dx_viewport_v1", "codec_registry", "sbe_fixed_v1"]
UNSUPPORTED = "UNSUPPORTED"
TOPIC = "quotes"
PUB = {"op": "PUBLISH", "topic": TOPIC, "key": "ACME", "data": DOCUMENT,
       "producerId": "p1", "producerSeq": str(2**53 + 2)}
SUB = {"op": "SUBSCRIBE", "sid": "unused", "mode": "live"}
VIEW = {"op": "SUBSCRIBE_VIEWPORT", "subId": "book", "limit": 1,
        "orderBy": {"field": "/size", "dir": "asc"}}


def controls():
    yield "patch", {"op": "PATCH", "topic": TOPIC, "key": "ACME", "baseVersion": "1",
                    "ops": [{"op": "replace", "path": "/size", "value": "1"}]}, UNSUPPORTED
    yield "bulk", {"op": "BATCH", "entries": [dict(PUB, rid="entry")]}, UNSUPPORTED
    for field, value in [("expiration", 500), ("ttlMs", 500), ("agentId", "test"),
                         ("delta", True), ("receipt", "REPLICATED"), ("schema", {})]:
        yield field, dict(PUB, **{field: value}), UNSUPPORTED
    yield "delete-expiry", {"op": "PUBLISH", "topic": TOPIC, "delete": True, "key": "ACME",
                            "expiration": 1}, UNSUPPORTED
    yield "unknown-field", dict(PUB, data=dict(DOCUMENT, extra=True)), "BAD_SCHEMA"
    yield "wrong-key", dict(PUB, key="BAD"), "BAD_SCHEMA"
    yield "stale-guard", dict(PUB, expectedVersion="99"), "REJECTED"
    yield "multi-topic-viewport", dict(VIEW, topics=[TOPIC, "other"]), UNSUPPORTED
    for name, fields, expected in [
        ("delta-read", {"delta": True}, UNSUPPORTED), ("history-mode", {"mode": "history"}, UNSUPPORTED),
        ("unknown-scope", {"conflationScope": "all"}, UNSUPPORTED),
        ("bad-filter", {"where": "/undeclared = 'x'"}, "BAD_FILTER"),
        ("generation", {"generation": 2}, "GENERATION_CHANGED")]:
        yield name, dict(SUB, topic=TOPIC, **fields), expected
    yield "history", {"op": "QUERY_AS_OF", "topic": TOPIC, "plan": {},
                      "asOf": {"generation": "g1", "offset": "1"}}, UNSUPPORTED
    yield "parameters", {"op": "QUERY", "topic": TOPIC, "params": {}, "plan": {}}, UNSUPPORTED
    yield "transaction", {"op": "TRANSACT", "topic": TOPIC, "producerId": "tx", "producerSeq": "1",
                          "txnId": "txn", "receipt": "local-durable", "entries": [PUB]}, "UNSUPPORTED_CAPABILITY"
    for op in ["ENQUEUE", "CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"]:
        yield op, {"op": op, "queue": TOPIC}, "UNSUPPORTED_CAPABILITY"
    measures = [{"as": "total", "fn": "sum", "field": "/size"}]
    for op, plan in [
        ("SUBSCRIBE_QUERY", {"plan": {"limit": 1}}),
        ("SUBSCRIBE_CHANGES", {"includeBefore": True, "includeAfter": True}),
        ("SUBSCRIBE_AGGREGATE", {"groupBy": ["/status"], "measures": measures}),
        ("SUBSCRIBE_WINDOW", {"timeField": "/eventTime", "groupBy": [], "measures": measures,
                              "window": {"kind": "tumbling", "sizeMs": 1000, "allowedLatenessMs": 200},
                              "latePolicy": "drop"})]:
        yield op, dict(plan, op=op, topic=TOPIC, sid="unused"), "TOPIC_UNAVAILABLE"
    for left, right in [(TOPIC, "other"), ("other", TOPIC)]:
        yield "join-"+left, {"op": "SUBSCRIBE_JOIN", "sid": "j", "leftTopic": left, "rightTopic": right,
                             "leftKey": "/symbol", "rightKey": "/symbol", "kind": "left",
                             "maxMatchesPerLeft": 1, "select": [{"source": "left", "path": "/symbol",
                                                                "as": "symbol"}]}, ("TOPIC_UNAVAILABLE" if left == TOPIC else "TOPIC_NOT_FOUND")


def deny(ws, name, data, expected=UNSUPPORTED):
    guard = expected == "REJECTED"
    response = request(ws, "ACK" if guard else "ERROR", rid="r-"+name, **data)
    actual = response["level" if guard else "code"]
    check(actual == expected and (not guard or response["offset"] == "1"), (name, expected, response))
    print(name, actual)


def native(url, protocol, fp):
    with connect(url, subprotocols=[protocol], proxy=None, close_timeout=2) as ws:
        check(ws.subprotocol == protocol, ws.subprotocol)
        request(ws, "WELCOME", op="HELLO", rid="h", versions=[1], capabilities=CAPS)
        fixed = protocol == "volts.sbe.v1"
        layout = json.loads(LAYOUT.read_bytes())
        metadata = ({"manifestHash": layout["manifestHash"], "layoutHash": fp} if fixed
                    else {"generation": 1, "fingerprint": fp})
        bind = {"op": "BIND", "topic": TOPIC, "access": "read" if fixed else "subscribe", **metadata}
        for extra in ["schema", "layout", "plugin", "path"]:
            deny(ws, protocol+"-"+extra, dict(bind, **{extra: "untrusted"}))
        mismatch = dict(bind)
        mismatch["layoutHash" if fixed else "fingerprint"] = "0" * 64
        deny(ws, protocol+"-identity", mismatch, "SCHEMA_MISMATCH")
        handle = request(ws, "BOUND", rid="b", **bind)["topicHandle"]
        for name, op in [("json", PUB), ("viewport", dict(VIEW, topic=TOPIC)),
                         ("projection", dict(SUB, topicHandle=handle, select=["/symbol"])),
                         ("delta", dict(SUB, topicHandle=handle, delta=True)),
                         ("named", dict(SUB, topic=TOPIC)), ("patch", {"op": "PATCH", "topicHandle": handle})]:
            deny(ws, protocol+"-"+name, op)
        writer = request(ws, "BOUND", rid="w", **dict(bind, access="write" if fixed else "publish"))["topicHandle"]
        body = PROTO if protocol == "flux.protobuf.v1" else OPEN
        if fixed:
            meta = struct.pack(">HHBBBBH4s", 0x8001, 10, 1, 1, 0, 0, 4, b"ACME")
            header = struct.pack(">IBBHIIQQQI", 44 + len(meta) + len(body), 1, 10, 0,
                                 writer, 0, 0, 0, 2, len(meta))
            strict = header + meta + body
        else:
            strict = frame(writer, 2, body, 2)
        for name, data, code in [("strict", strict, UNSUPPORTED), ("truncated", strict[:42], "INVALID_FRAME"),
                                 ("concatenated", strict + strict, "INVALID_FRAME")]:
            ws.send(bytes(data))
            reply = receive(ws)
            print(protocol, name, reply.get("code"), flush=True)
            check(reply["op"] == "ERROR" and reply["code"] == code, reply)


def admin(port):
    for path, data in [("sow?topic=quotes", None), ("views?topic=quotes", None),
                       ("views/status?topic=quotes", None), ("sql", {"topic": TOPIC, "sql": "SELECT * FROM quotes"}),
                       ("replication/promote", {}), ("replication/fence", {}), ("/replication/v1/stream", None)]:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            target = path if path.startswith("/") else "/admin/v1/" + path
            if data is None:
                conn.request("GET", target)
            else:
                conn.request("POST", target, json.dumps(data), {"Content-Type": "application/json"})
            response = conn.getresponse()
            result = json.load(response)
            print(target, response.status, result.get("code"))
            check(response.status == 409 and result == {"code": UNSUPPORTED}, result)
        finally:
            conn.close()


def startup(bins, out):
    """Test incompatible operator modes and application metadata before activation."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
    queue = out / "queues.json"
    queue.write_text(json.dumps([{"name": "q", "tenant": "desk", "maxJobs": 100,
                                  "maxBytes": 1048576, "maxAttempts": 3, "maxLeaseMs": 30000,
                                  "maxIdentities": 300}]))
    cases = [
        ("transactions", ["--transactions"]), ("queues", ["--work-queues", queue]),
        ("replica", ["--replicate-from", "ws://127.0.0.1:1"]),
        ("sync-replica", ["--replication-sync-ack"]), ("legacy-root", ["--data-dir", "r2"]),
        ("cluster", ["--cluster-dir", "cluster", "--cluster-node-id", "1"]),
        ("read-only-create", ["--native-read-only"]), ("no-bind-writer", ["--native-no-bind"]),
        ("duplicate-layout", ["--codec-layout", LAYOUT]),
        ("template-collision", ["--topic-manifest", MANIFEST, "--codec-layout", LAYOUT]),
        ("agent-topic", []), ("agent-field", []), ("join-source", [])]
    standalone = "native layouts require standalone"
    reasons = {"transactions": "transactions require local journaled storage",
               "queues": "named queues require standalone storage",
               "sync-replica": "--replication-sync-ack needs --data-dir",
               "legacy-root": "cannot be used with '--data-dir",
               "read-only-create": "cannot be used with '--native-read-only'",
               "template-collision": "duplicate template ID for schema/version",
               "agent-topic": "ineligible native topic agent.test",
               "agent-field": "ineligible native topic quotes",
               "join-source": "ineligible native topic securities"}
    for name, extra in cases:
        manifest = out / "test.yaml"
        layout = out / "test.json"
        data = MANIFEST.read_text()
        config = json.loads(LAYOUT.read_bytes())
        if name in ("agent-topic", "join-source"):
            config["topic"] = "agent.test" if name == "agent-topic" else "securities"
            data = data.replace("topic: quotes", "topic: " + config["topic"])
        if name == "template-collision":
            # Two individually valid topics, different enum mappings, same
            # schema ID, version and template ID. Count checks alone pass.
            data = data.replace("topic: quotes", "topic: quotes2")
            config["topic"] = "quotes2"
            config["fields"][4]["codes"][0]["code"] = 10
        if name == "agent-field":
            data = data.replace("symbol", "agentId")
            config["fields"][0]["name"] = "agentId"
        manifest.write_text(data)
        config["manifestHash"] = json.loads(subprocess.check_output([bins / "volts-layout", manifest]))["schemaHash"]
        layout.write_text(json.dumps(config))
        root = out / ("state-" + name)
        with reserve_port() as ws, reserve_port() as admin:
            ports = [f"127.0.0.1:{s.getsockname()[1]}" for s in (ws, admin)]
        args = [bins / "volts-broker", "--ws-bind", ports[0], "--admin-bind", ports[1],
                "--codec-registry", "--topic-manifest", manifest, "--codec-layout", layout,
                "--native-data-dir", root, "--create-native-root", *extra]
        result = subprocess.run(args, cwd=out, env=env, capture_output=True, text=True, timeout=10)
        message = result.stdout + result.stderr
        reason = reasons.get(name, standalone)
        check(result.returncode > 0 and reason in message and not root.exists()
              and "websocket listening" not in message, (name, message))
        print("startup", name, result.returncode, next(s for s in message.splitlines() if reason in s), flush=True)


def sweep(bins, out):
    fp = json.loads(subprocess.check_output([bins / "volts-layout", MANIFEST, LAYOUT]))["fingerprint"]
    store = out / "journal"
    with broker(bins / "volts-broker", out, "live", store, create=True) as (url, _, port):
        with peer(url, fp) as writer:
            publish(writer, 1, OPEN, sys.stdout)
            saved = inventory(store)
            with peer(url, fp, access="subscribe") as (reader, handle):
                request(reader, "ACCEPTED", op="SUBSCRIBE", rid="watch", sid="watch", mode="live",
                        topicHandle=handle)
                for protocol in [None, "flux.json.v1"]:
                    with connect(url, subprotocols=[protocol] if protocol else None, close_timeout=2, proxy=None) as ws:
                        check(ws.subprotocol == protocol, protocol)
                        request(ws, "WELCOME", op="HELLO", rid="hello", versions=[1], capabilities=CAPS)
                        for name, command, code in controls():
                            deny(ws, (protocol or "default")+"-"+name, command, code)
                            check(inventory(store) == saved, name)
                for protocol in ["flux.sbe.v1", "flux.protobuf.v1", "volts.sbe.v1"]:
                    native(url, protocol, fp)
                    check(inventory(store) == saved, protocol)
                admin(port)
                json_snapshot(url, 1)
                check(inventory(store) == saved, "durable state changed")
                state = stats(port)
                check(state["committedOffset"] == state["sowRows"] == 1 and state["liveRows"] == 0, state)
                publish(writer, 2, OPEN, sys.stdout)
                event = receive(reader)
                check(struct.unpack_from(">Q", event, 16)[0] == 2 and event[72:] == OPEN, event)
                print("Unchanged journal, snapshot and offset 1. First delivered event was fresh offset 2.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    bins = parser.parse_args().bin_dir.resolve()
    print("broker", hashlib.sha256((bins / "volts-broker").read_bytes()).hexdigest())
    with tempfile.TemporaryDirectory() as folder:
        startup(bins, Path(folder))
        sweep(bins, Path(folder))
    print("P01-A03 unsupported operation checks PASS")
