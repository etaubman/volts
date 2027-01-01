#!/usr/bin/env python3
"""P10-A02/A03. Protected display events and plan lifetime on a private broker."""
import argparse
from contextlib import ExitStack
import hashlib
import http.client
import json
from pathlib import Path
import tempfile
import time

from native_readers import SEED, broker, bundle, change, frame, peer, publish, stats
from native_recovery import check, receive, request

DISPLAY = {"conflationScope": "replaceable_state", "conflationMs": 60000,
           "criticalEvent": {"field": "/size", "equals": "7"}}


def quote(key, size, status="OPEN"):
    return dict(SEED[1], symbol=key, size=str(size), status=status, imbalance="1")


def writer(stack, url, token, fingerprint):
    ws = peer(stack, url, token, binary=True)
    bound = request(ws, "BOUND", op="BIND", rid="bind", access="publish", topic="quotes",
                    fingerprint=fingerprint, generation=1)
    return ws, bound["topicHandle"]


def released(port):
    deadline = time.monotonic() + 10
    while stats(port)["heldBytes"]:
        check(time.monotonic() < deadline, "unreleased queue or rank index")
        time.sleep(.02)


def protected_bursts(url, port, token, publisher):
    key = "TICK"
    barriers = [quote(key, 3, status) for status in ("FILLED", "CANCELED", "REJECTED")]
    barriers += [quote(key, 7), dict(quote(key, 9), imbalance="-1"), None]
    expected = []
    with ExitStack() as stack:
        ws = peer(stack, url, token)
        epoch = request(ws, "ACCEPTED", op="SUBSCRIBE", rid="s", topic="quotes", sid="d",
                        mode="live", where="/imbalance >= '0'", **DISPLAY)["epoch"]
        for i, barrier in enumerate(barriers):
            first = 3 * i + 1
            latest = quote(key, 100 + first)
            publish(*publisher, first, key, quote(key, 200 + first))
            publish(*publisher, first + 1, key, latest)
            publish(*publisher, first + 2, key, barrier)
            expected.append(("UPSERT", str(first + 1), key, latest))
            if barrier is None or barrier["imbalance"] == "-1":
                reason = "DELETE" if barrier is None else "FILTER_EXIT"
                expected.append(("REMOVE", str(first + 2), key, reason))
            else:
                expected.append(("UPSERT", str(first + 2), key, barrier))
        actual = [change(frame(ws, "d", epoch, i + 1)) for i in range(len(expected))]
        check(actual == expected, actual)
        request(ws, "PONG", op="PING", rid="barrier")
        counters = stats(port)
        check(counters["liveRows"] == len(expected) and counters["heldBytes"] == 0
              and counters["protected"] == counters["replaced"] == len(barriers), counters)
        print("protected_bursts", {k: counters[k] for k in ("protected", "replaced", "heldBytes")},
              [(item[1], item[-1] if item[0] == "REMOVE" else item[-1]["status"]) for item in actual], flush=True)
    return 3 * len(barriers)


def revoke(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        body = json.dumps({"kind": "topic", "principal": "display", "topic": "quotes"})
        conn.request("POST", "/admin/v1/auth/revoke", body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        data = json.loads(response.read())
        check(response.status == 200 and data["enforced"] and data["sessionsPending"] == 0, data)
        return data["revision"]
    finally:
        conn.close()


def subscribe(ws, cut, rows, desc):
    accepted = request(ws, "ACCEPTED", op="SUBSCRIBE_VIEWPORT", rid="sub", subId="book", topic="quotes",
                       where="/status = 'OPEN'", limit=2, **DISPLAY,
                       orderBy={"field": "/size", "dir": "desc" if desc else "asc"})
    begin, items, end = [receive(ws) for _ in range(3)]
    check([begin["op"], items["op"], end["op"]] == ["VIEWPORT_BEGIN", "VIEWPORT_ROWS", "VIEWPORT_END"]
          and all(frame["subId"] == "book" for frame in [begin, items, end])
          and begin["committedOffset"] == str(cut) and end["count"] == 2, (begin, items, end))
    order = sorted(rows, key=lambda k: ((-1 if desc else 1) * int(rows[k][1]["size"]), k))
    expected = [{"key": key, "topic": "quotes", "data": rows[key][1], "version": str(rows[key][0]), "index": i}
                for i, key in enumerate(order[:2])]
    check(items["rows"] == expected, (expected, items))
    return accepted["epoch"], order


def plan_churn(stack, url, port, tokens, publisher, fingerprint, cut):
    rows = {}
    for i, key in enumerate("ABC", 1):
        cut += 1
        doc = quote(key, i)
        publish(*publisher, cut, key, doc)
        rows[key] = cut, doc
    epochs = []
    held = []
    ws = peer(stack, url, tokens[2])
    for i, action in enumerate(["cancel", "disconnect", "cancel", "revoke"]):
        epoch, order = subscribe(ws, cut, rows, i % 2 == 1)
        check(epoch not in epochs, epoch)
        if epochs:
            error = request(ws, "ERROR", op="UNSUBSCRIBE", rid="old", sid="book", epoch=epochs[-1])
            check(error["code"] == "BAD_SCHEMA", error)
        epochs.append(epoch)
        delta = request(ws, "VIEWPORT_DELTA", op="MOVE_VIEWPORT", rid="move", subId="book", offset=1, limit=2)
        check(delta["epoch"] == epoch and delta["dseq"] == "1" and delta["committedOffset"] == str(cut)
              and [r["key"] for r in delta["leave"]] == order[:1]
              and [r["key"] for r in delta["enter"]] == order[2:]
              and [r["key"] for r in delta["reposition"]] == order[1:2], delta)

        # Keep a replaceable update behind the timer as the old plan dies.
        index = stats(port)["heldBytes"]
        cut += 1
        doc = quote("A", 10 + i)
        rows["A"] = cut, doc
        publish(*publisher, cut, "A", doc)
        pending = stats(port)["heldBytes"]
        check(0 < index < pending, (index, pending))
        held.append((index, pending))
        if action == "cancel":
            ws.send(json.dumps({"op": "UNSUBSCRIBE", "rid": "cancel", "sid": "book", "epoch": epoch}))
            end, ack = receive(ws), receive(ws)
            check(end["op"] == "END" and end["epoch"] == epoch and end["sid"] == "book"
                  and ack["op"] == "ACK" and ack["rid"] == "cancel", (end, ack))
        elif action == "disconnect":
            ws.close()
            ws = peer(stack, url, tokens[2])
        else:
            revision = revoke(port)
            denial = receive(ws)
            check(denial["code"] == "AUTH_REVOKED" and denial["sid"] == "book"
                  and denial["revision"] == revision, denial)
            error = request(ws, "ERROR", op="SUBSCRIBE_VIEWPORT", rid="retry", subId="book", topic="quotes")
            check(error["code"] == "DENIED", error)
        released(port)

    # A fresh authorized session sees the current cut only. The revoked peer
    # must see neither the abandoned queue nor the new protected change.
    fresh = peer(stack, url, tokens[0])
    epoch, _ = subscribe(fresh, cut, rows, False)
    check(epoch not in epochs, epoch)
    publish(*writer(stack, url, tokens[0], fingerprint), cut + 1, "B", quote("B", 7))
    item = frame(fresh, "book", epoch, 1)
    check(item["op"] == "VIEWPORT_DELTA" and item["committedOffset"] == str(cut + 1)
          and any(r["key"] == "B" and r["version"] == str(cut + 1) for r in item["reposition"]), item)
    request(ws, "PONG", op="PING", rid="safe")
    fresh.close()
    released(port)
    check(stats(port)["liveRows"] == 13, "obsolete plan delivered a change")
    print("plan_churn", {"epochs": epochs + [epoch], "rankAndPendingBytes": held, "heldAfter": 0,
                         "revokedRevision": revision, "lastCut": cut + 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    bins = parser.parse_args().bin_dir.resolve()
    binary = bins / "volts-broker"
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        fingerprint = bundle(bins, folder)
        print("broker sha256", hashlib.sha256(binary.read_bytes()).hexdigest(), "layout", fingerprint, flush=True)
        with broker(binary, folder, indexed=True, display=True) as (url, port, tokens), ExitStack() as stack:
            publisher = writer(stack, url, tokens[0], fingerprint)
            cut = protected_bursts(url, port, tokens[2], publisher)
            plan_churn(stack, url, port, tokens, publisher, fingerprint, cut)
        print("PASS P10-A02 P10-A03 for the tested ranked display profile")


if __name__ == "__main__":
    main()
