#!/usr/bin/env python3
"""P04-A02, P08-A02, P09-A03. Exercise two disposable native brokers."""
import argparse
from contextlib import contextmanager, ExitStack
from decimal import Decimal
import hashlib
from itertools import combinations
import json
import operator
import os
from pathlib import Path
import secrets
import struct
import subprocess
import tempfile
import time

from websockets.sync.client import connect

from native_bench import SPEC, reserve_port, stats
from native_recovery import check, receive, request

TYPES = {"symbol": "string", "status": "string", "price": "decimal", "size": "int",
         "imbalance": "int", "eventTime": "timestamp"}
OPS = {"eq": operator.eq, "ne": operator.ne, "lt": operator.lt, "lte": operator.le,
       "gt": operator.gt, "gte": operator.ge}
STATUS = ["OPEN", "FILLED", "CANCELED", "REJECTED"]
SIGNED = [-2**63, -2**53-1, -2**53, 2**63-2, 2**63-1]
UNSIGNED = [0, 2**53, 2**53+1, 2**64-2, 2**64-1]
PRICES = ["-99999999999999.9999", "-0.0001", "0.0000", "99999999999999.9998", "99999999999999.9999"]
SEED = [{"symbol": key, "status": STATUS[i % 4], "price": PRICES[i], "size": str(UNSIGNED[i]),
         "imbalance": str(SIGNED[i]), "eventTime": str(SIGNED[4-i])}
        for i, key in enumerate(["Z ", "Z", "A ", "A", "0"])]
SUFFIX = [(key, None if i is None else dict(SEED[i], symbol=key)) for key, i in
          [("Z ", 1), ("Z ", 1), ("Z ", 4), ("A", None), ("A", 0), ("A ", 3), ("Z", 2), ("0", None)]]
END = len(SEED) + len(SUFFIX)


def bundle(bins, folder):
    # Add an explicit signed field alongside the signed timestamp. Independent
    # packing below fixes its offset and width without using the Rust encoder.
    manifest = folder / "quote.yaml"
    manifest.write_text((SPEC / "quote.yaml").read_text().rstrip() +
                        "\n  imbalance: {type: int64, required: true, wire: decimal-string}\n")
    compiler = bins / "volts-layout"
    layout = json.loads((SPEC / "quote.layout.json").read_text())
    layout.update(blockLength=49, manifestHash=json.loads(subprocess.check_output([compiler, manifest]))["schemaHash"])
    layout["fields"].append({"name": "imbalance", "id": 6, "offset": 41, "width": 8})
    path = folder / "layout.json"
    path.write_text(json.dumps(layout))
    return json.loads(subprocess.check_output([compiler, manifest, path]))["fingerprint"]


@contextmanager
def broker(binary, folder, indexed, *, display=False):
    principals = [("full", ["writer", "reader"]), ("scoped", ["reader"])]
    if display:
        principals.append(("display", ["reader"]))
    tokens = [secrets.token_hex(32) for _ in principals]
    (folder / "auth.json").write_text(json.dumps({"principals": [
        {"id": name, "tenant": "test", "topics": ["quotes", "other"] if name == "display" else ["quotes"],
         "roles": roles,
         "tokenSha256": [hashlib.sha256(token.encode()).hexdigest()]}
        for (name, roles), token in zip(principals, tokens, strict=True)]}))
    (folder / "fields.json").write_text(json.dumps([
        {"principal": "scoped", "topic": "quotes", "fields": ["symbol", "size"]}]))
    with reserve_port() as ws, reserve_port() as admin:
        port, other = ws.getsockname()[1], admin.getsockname()[1]
    cmd = [binary, "--ws-bind", f"127.0.0.1:{port}", "--admin-bind", f"127.0.0.1:{other}",
           "--codec-registry", "--native-mixed", "--topic-manifest", "quote.yaml", "--codec-layout", "layout.json",
           "--auth-file", "auth.json", "--read-fields", "fields.json"]
    if indexed:
        indexes = [{"topic": "quotes", "name": "by_" + name, "kind": "equality", "fields": ["/" + name],
                    "type": "number" if t in ("decimal", "int") else t, "maxKeys": 100, "maxBytes": 65536}
                   for name, t in TYPES.items()]
        (folder / "indexes.json").write_text(json.dumps(indexes))
        cmd += ["--query-indexes", "indexes.json"]
    env = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
    with subprocess.Popen(cmd, env=env, cwd=folder, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL) as child:
        try:
            deadline = time.monotonic() + 20
            while True:
                check(child.poll() is None and time.monotonic() < deadline, "broker startup")
                try:
                    if stats(other)["committedOffset"] == 0:
                        break
                except OSError:
                    time.sleep(.03)
            yield f"ws://127.0.0.1:{port}/v1/ws", other, tokens
        finally:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=10)


def peer(stack, url, token, binary=False):
    profile = "flux.sbe.v1" if binary else "flux.json.v1"
    ws = stack.enter_context(connect(url, subprotocols=[profile], compression=None, close_timeout=2))
    check(ws.subprotocol == profile, profile)
    request(ws, "WELCOME", op="HELLO", rid="hello", client="native-readers", token=token, versions=[1],
            capabilities=["codec_registry"] if binary else ["dx_extensions_v1", "dx_read_v1", "dx_query_v1"])
    return ws


def publish(writer, handle, offset, key, doc):
    symbol = key.encode("ascii")
    body = b"" if doc is None else struct.pack(
        "<HHHH16sqQqBq", 49, 1, 42, 1, symbol, int(Decimal(doc["price"]).scaleb(4)), int(doc["size"]),
        int(doc["eventTime"]), STATUS.index(doc["status"]) + 1, int(doc["imbalance"]))
    meta = struct.pack(">BBBBHHQQ", 1, int(not body), 0, 0, len(symbol), 0, 0, 0) + symbol
    ext = struct.pack(">HH", 0x8051, len(meta)) + meta
    header = struct.pack(">IBBHIIQQQI", 44 + len(ext) + len(body), 1, 10, 0, handle, 0, 0, 0, offset, len(ext))
    writer.send(header + ext + body)
    ack = receive(writer)
    check(ack["op"] == "ACK" and ack["rid"] == ack["offset"] == ack["version"] == str(offset)
          and ack["level"] == ack["achieved"] == "APPLIED", ack)


def projection_reuse(url, port, tokens, writer, handle):
    with ExitStack() as stack:
        shapes = [("symbol", "size")] * 20 + [("symbol", *fields) for fields in combinations(list(TYPES)[1:], 2)]
        sockets = []
        for i, names in enumerate(shapes):
            ws = peer(stack, url, tokens[int(i < 20)])
            if i == 0:
                error = request(ws, "ERROR", op="SUBSCRIBE", rid="no", topic="quotes", sid="no", select=["/price"])
                check(error["code"] == "DENIED", error)
            request(ws, "ACCEPTED", op="SUBSCRIBE", rid="p", topic="quotes", sid="s",
                    mode="live", select=["/" + name for name in names])
            sockets.append(ws)
        publish(writer, handle, 1, SEED[0]["symbol"], SEED[0])
        for ws, names in zip(sockets, shapes, strict=True):
            event = receive(ws)
            check(event["op"] == "UPSERT" and event["sid"] == "s" and event["key"] == SEED[0]["symbol"]
                  and event["version"] == event["offset"] == event["dseq"] == "1"
                  and event["data"] == {name: SEED[0][name] for name in names}, event)
        counters = stats(port)
        check(counters["liveRows"] == 30 and counters["jsonConversions"] == 11
              and counters["projectionHits"] == 19 and 0 < counters["cacheBytes"] <= 1 << 20, counters)
        print("projection_reuse", {k: counters[k] for k in ("liveRows", "jsonConversions", "projectionHits", "cacheBytes")})


def scalar(name, value):
    return {"string": str, "int": int, "timestamp": int, "decimal": Decimal}[TYPES[name]](value)


def oracle(name, op, literal):
    def matches(doc):
        return doc is not None and OPS[op](scalar(name, doc[name]), scalar(name, literal))
    rows = {doc["symbol"]: doc for doc in SEED}
    initial = sorted((doc["symbol"], str(i), doc) for i, doc in enumerate(SEED, 1) if matches(doc))
    changes = []
    for i, (key, new) in enumerate(SUFFIX, len(SEED) + 1):
        old = rows.get(key)
        rows[key] = new
        if matches(new):
            changes.append(("UPSERT", str(i), key, new))
        elif matches(old):
            changes.append(("REMOVE", str(i), key, "DELETE" if new is None else "FILTER_EXIT"))
    return initial, changes


def frame(ws, sid, epoch, dseq):
    value = receive(ws)
    check(value.get("sid") == sid and value["epoch"] == epoch and value["dseq"] == str(dseq), value)
    return value


def marker(ws, sid, epoch, dseq, op, cut, total=None):
    item = frame(ws, sid, epoch, dseq)
    check(item["op"] == op and item["cut"] == {"0": str(cut)}
          and (total is None or item["count"] == str(total)), item)


def change(value):
    check(value["version"] == value["offset"], value)
    if value["op"] == "REMOVE":
        check("data" not in value, value)
        data = value["reason"]
    else:
        data = value["data"]
    return value["op"], value["offset"], value["key"], data


def expression(field, op, value):
    return {"v": 1, "op": op, "field": "/" + field, "value": {"type": TYPES[field], "value": value}}


def exact_comparisons(stack, url, token, indexed):
    plans = []
    for field in TYPES:
        ws = peer(stack, url, token)
        keys = sorted({row[field] for row in SEED}, key=lambda v: scalar(field, v))
        for literal in [keys[0], keys[len(keys) // 2], keys[-1]]:
            for op in OPS:
                sid = str(len(plans))
                predicate = expression(field, op, literal)
                explain = request(ws, "QUERY_EXPLAIN", op="EXPLAIN_QUERY", rid="ex" + sid, topic="quotes",
                                  plan={"filter": predicate})
                chosen = indexed and op == "eq"
                check(explain["strategy"] == ("index" if chosen else "scan")
                      and (not chosen or explain["index"]["name"] == "by_" + field), explain)
                initial, suffix = oracle(field, op, literal)
                accepted = request(ws, "ACCEPTED", op="SUBSCRIBE", rid=sid, sid=sid, topic="quotes",
                                   mode="snapshot_live", where=predicate)
                epoch = accepted["epoch"]
                marker(ws, sid, epoch, 1, "SNAPSHOT_BEGIN", len(SEED))
                for dseq, (key, version, doc) in enumerate(initial, 2):
                    value = frame(ws, sid, epoch, dseq)
                    check(value["op"] == "ROWS" and value["rows"] == [{"key": key, "version": version, "data": doc}],
                          (predicate, value))
                marker(ws, sid, epoch, len(initial) + 2, "SNAPSHOT_END", len(SEED), len(initial))
                plans.append((ws, sid, epoch, predicate, len(initial) + 2, suffix))
    invalid = [expression(name, "eq", text) for name, text in [
        ("size", str(2**64)), ("imbalance", str(-2**63-1)), ("eventTime", str(2**63)),
        ("symbol", "A" * 17), ("status", "ABSENT"), ("price", "0.00001")]]
    invalid += ["/symbol = 123", {"v": 1, "op": "unknown", "field": "/price"}]
    for i, predicate in enumerate(invalid):
        error = request(ws, "ERROR", op="SUBSCRIBE", rid=f"bad{i}", sid=f"bad{i}", topic="quotes", where=predicate)
        check(error["code"] == "BAD_FILTER", error)
    print("exact_comparisons", {"plans": len(plans), "rejected": len(invalid),
                                "indexed": sum(indexed and p[3]["op"] == "eq" for p in plans)})
    return plans


def membership(plans):
    # Each socket multiplexes one field. Only per-subscription order is defined.
    live = {sid: [] for _, sid, *_ in plans}
    for ws in dict.fromkeys(p[0] for p in plans):
        subs = {sid: (epoch, base) for peer_ws, sid, epoch, _, base, _ in plans if peer_ws is ws}
        for _ in range(sum(len(p[-1]) for p in plans if p[0] is ws)):
            item = receive(ws)
            sid = item["sid"]
            epoch, base = subs[sid]
            check(item["epoch"] == epoch and item["dseq"] == str(base + len(live[sid]) + 1), item)
            live[sid].append(change(item))
    for ws, sid, _, predicate, _, suffix in plans:
        check(live[sid] == suffix, (predicate, live[sid], suffix))
        replay = "re" + sid
        epoch = request(ws, "ACCEPTED", op="SUBSCRIBE", rid=replay, sid=replay, topic="quotes",
                        where=predicate, bookmark=str(len(SEED)))["epoch"]
        marker(ws, replay, epoch, 1, "REPLAY_BEGIN", END)
        observed = [change(frame(ws, replay, epoch, i)) for i in range(2, len(suffix) + 2)]
        check(observed == suffix, (predicate, observed, suffix))
        marker(ws, replay, epoch, len(suffix) + 2, "REPLAY_END", END, len(suffix))
    return live


def run(binary, folder, fingerprint, indexed):
    with broker(binary, folder, indexed) as (url, port, tokens), ExitStack() as stack:
        writer = peer(stack, url, tokens[0], binary=True)
        handle = request(writer, "BOUND", op="BIND", rid="bind", access="publish", topic="quotes",
                         fingerprint=fingerprint, generation=1)["topicHandle"]
        projection_reuse(url, port, tokens, writer, handle)
        for offset, doc in enumerate(SEED[1:], 2):
            publish(writer, handle, offset, doc["symbol"], doc)
        plans = exact_comparisons(stack, url, tokens[0], indexed)
        for offset, (key, doc) in enumerate(SUFFIX, len(SEED) + 1):
            publish(writer, handle, offset, key, doc)
        events = membership(plans)
        counters = stats(port)
        total = sum(map(len, events.values()))
        check(counters["liveRows"] == total + 30 and counters["replayRows"] == total
              and counters["snapshotRows"] == sum(p[4] - 2 for p in plans)
              and counters["committedOffset"] == END and counters["heldBytes"] == counters["slowReaders"] == 0,
              counters)
        print("membership", {k: counters[k] for k in ("snapshotRows", "liveRows", "replayRows", "heldBytes")})
        return events


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    bins = parser.parse_args().bin_dir.resolve()
    binary = bins / "volts-broker"
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        fingerprint = bundle(bins, folder)
        print("broker sha256", hashlib.sha256(binary.read_bytes()).hexdigest(), "layout", fingerprint, flush=True)
        scan = run(binary, folder, fingerprint, False)
        indexed = run(binary, folder, fingerprint, True)
        check(scan == indexed, "scan and indexed plans diverged")
        print("PASS P04-A02 P08-A02 P09-A03 for the tested fixed quote profile")


if __name__ == "__main__":
    main()
