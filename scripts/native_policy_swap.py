"""P05-A03 and P09-A02. Run only with an isolated child broker and random test credentials.
The field allowlists are fixed at startup. Revoke both ephemeral credentials and
reassign each to the other principal with the admin API before reconnecting.
"""
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

from websockets.exceptions import ConnectionClosed
from native_readers import stats, reserve_port, bundle, peer, publish, request, receive, check, SEED

ROLES = ("full", "scoped")
VISIBLE = {"symbol", "size"}
ROWS = [dict(SEED[0], symbol="ACME"), dict(SEED[1], symbol="HIDDEN")]


def fingerprint(token):
    return hashlib.sha256(token.encode()).hexdigest()


def grant(name, token):
    return {"id": name, "tenant": "fixture", "topics": ["quotes"],
            "roles": ["reader", "writer"] if name == "full" else ["reader"],
            "tokenSha256": [fingerprint(token)]}


@contextmanager
def broker(binary, folder, tokens):
    (folder / "auth.json").write_text(json.dumps(
        {"principals": [grant(name, token) for name, token in zip(ROLES, tokens)]}))
    (folder / "fields.json").write_text(json.dumps([{
        "principal": "scoped", "topic": "quotes", "fields": sorted(VISIBLE),
        "predicate": {"v": 1, "op": "eq", "field": "/status", "value": {"type": "string", "value": "OPEN"}}}]))
    with reserve_port() as ws, reserve_port() as admin:
        port, other = ws.getsockname()[1], admin.getsockname()[1]
    cmd = [binary, "--ws-bind", f"127.0.0.1:{port}", "--admin-bind", f"127.0.0.1:{other}",
           "--codec-registry", "--native-mixed", "--topic-manifest", "quote.yaml",
           "--codec-layout", "layout.json", "--auth-file", "auth.json", "--read-fields", "fields.json"]
    env = {k: v for k, v in os.environ.items() if not k.startswith("VOLTS_")}
    with subprocess.Popen(cmd, cwd=folder, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            deadline = time.monotonic() + 15
            while True:
                check(proc.poll() is None and time.monotonic() < deadline, "startup")
                try:
                    if stats(other)["committedOffset"] == 0:
                        break
                except OSError:
                    time.sleep(.03)
            yield f"ws://127.0.0.1:{port}/v1/ws", other
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)


def policy(port, op, data):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request("POST", "/admin/v1/auth/" + op, json.dumps(data), {"Content-Type": "application/json"})
        response = conn.getresponse()
        result = json.load(response)
        check(response.status == 200 and result["enforced"] and result["sessionsPending"] == 0, result)
        print(op, "revision", result["revision"], "sessionsPending", result["sessionsPending"])
        return result["revision"]
    finally:
        conn.close()


def bind(ws, fp, access, allowed):
    result = request(ws, "BOUND" if allowed else "ERROR", op="BIND", rid="b", generation=1,
                     access=access, topic="quotes", fingerprint=fp)
    if allowed:
        return result["topicHandle"]
    check(result["code"] == "DENIED" and "topicHandle" not in result and "fingerprint" not in result, result)


def reads(stack, url, tokens, fp):
    clients = []
    for i, token in enumerate(tokens):
        allowed = i == 0
        binary = peer(stack, url, token, binary=True)
        bind(binary, fp, "subscribe", allowed)
        json_peer = peer(stack, url, token)
        clients.extend([binary, json_peer])
        expected = ROWS if allowed else [{k: ROWS[0][k] for k in VISIBLE}]
        for sid in ["first", "warm"]:
            request(json_peer, "ACCEPTED", op="SUBSCRIBE", rid=sid, sid=sid, topic="quotes",
                    **({} if allowed else {"select": ["/symbol","/size"]}))
            check(receive(json_peer)["op"] == "SNAPSHOT_BEGIN", sid)
            observed = []
            while True:
                message = receive(json_peer)
                if message["op"] == "SNAPSHOT_END":
                    check(message["count"] == str(len(expected)), message)
                    break
                check(message["op"] == "ROWS", message)
                observed.extend(r["data"] for r in message["rows"])
            check(observed == expected, observed)
        count = request(json_peer, "COUNT_RESULT", op="COUNT", rid="c", topic="quotes")
        check(count["count"] == str(len(expected)) and count["exact"], count)
        for k, doc in enumerate(ROWS):
            row = request(json_peer, "GET_RESULT", op="GET", rid="g", topic="quotes", key=doc["symbol"])
            if k >= len(expected):
                check(not row["found"] and "row" not in row, row)
            else:
                check(row["found"] and row["row"]["data"] == expected[k], row)
        if not allowed:
            for bad in [{"select": ["/symbol","/size"], "where": "/price = '0.0000'"}, {"select": ["/price"]}]:
                error = request(json_peer, "ERROR", op="SUBSCRIBE", rid="bad", sid="bad",
                                topic="quotes", mode="live", **bad)
                check(error["code"] == "DENIED", error)
        print(ROLES[i], "visible", count["count"], "fields", sorted(expected[0]),
              "binary", "BOUND" if allowed else "DENIED", "snapshot/GET/COUNT PASS")
    return clients


def fragment_bind(url, admin, fp, token):
    # Confirm a complete text payload was received as an unfinished WebSocket
    # message by exchanging a ping before the final continuation.
    with ExitStack() as stack:
        ws = peer(stack, url, token, binary=True)
        stale = bind(ws, fp, "subscribe", True)
        pending = json.dumps({"op": "BIND", "rid": "fragment", "generation": 1,
                              "access": "subscribe", "topic": "quotes", "fingerprint": fp}).encode()
        with ws.send_context():
            ws.protocol.send_text(pending, fin=False)
        check(ws.ping(b"bind").wait(10), "no pong during fragmented BIND")
        revision = policy(admin, "revoke", {"kind": "topic", "principal": "full", "topic": "quotes"})
        with ws.send_context():
            ws.protocol.send_continuation(b"", fin=True)
        err = receive(ws)
        check(err["rid"] == "fragment" and err["code"] == "DENIED" and "topicHandle" not in err, err)
        bind(ws, fp, "subscribe", False)
        denied = request(ws, "ERROR", op="SUBSCRIBE", rid="stale", sid="old", topicHandle=stale)
        check(denied["code"] == "INVALID_HANDLE", denied)
        check(policy(admin, "principals", grant("full", token)) > revision, "grant failed")
        check(bind(ws, fp, "subscribe", True) != stale, "old handle reused")
        print("P05-A03 policy change during fragmented BIND PASS")


def swap(bins, folder):
    tokens = [secrets.token_hex(32) for _ in ROLES]
    binary = bins / "volts-broker"
    fp = bundle(bins, folder)
    print("broker", hashlib.sha256(binary.read_bytes()).hexdigest(), "layout", fp)
    with broker(binary, folder, tokens) as (url, admin):
        with ExitStack() as seed:
            writer = peer(seed, url, tokens[0], binary=True)
            handle = bind(writer, fp, "publish", True)
            for i, doc in enumerate(ROWS, 1):
                publish(writer, handle, i, doc["symbol"], doc)
        with ExitStack() as active:
            before = reads(active, url, tokens, fp)
            warm = stats(admin)
            check(warm["projectionHits"] >= 3 and warm["cacheBytes"] > 0, warm)
            print("warm", warm["projectionHits"], "hits", warm["cacheBytes"], "bytes")
            revisions = [policy(admin, "revoke", {"kind": "token", "tokenSha256": fingerprint(t)})
                         for t in tokens]
            for ws in before:
                revoked = 0
                try:
                    while True:
                        response = receive(ws, 5)
                        check(isinstance(response, dict) and response.get("code") == "AUTH_REVOKED"
                              and response.get("revision") in revisions, response)
                        revoked += 1
                except ConnectionClosed as e:
                    check(revoked and e.rcvd and e.rcvd.code == 1008, e)
            print("four revoked sessions closed with no additional business data")
            tokens.reverse()
            for name, token in zip(ROLES, tokens):
                policy(admin, "principals", grant(name, token))
            check(stats(admin)["cacheBytes"] == warm["cacheBytes"], "cache was not warm across policy update")
            after = reads(active, url, tokens, fp)
            fresh = stats(admin)
            check(fresh["projectionHits"] >= warm["projectionHits"] + 3, fresh)
            print("after reassignment", fresh["projectionHits"], "hits", fresh["cacheBytes"], "bytes")
            writer = peer(active, url, tokens[0], binary=True)
            handle = bind(writer, fp, "publish", True)
            filtered = dict(ROWS[0], status="FILLED", size="51")
            publish(writer, handle, 3, "ACME", filtered)
            for idx in [1, 3]:
                changes = [receive(after[idx]) for _ in range(2)]
                check({item["sid"] for item in changes} == {"first", "warm"}, changes)
                for event in changes:
                    check(event["offset"] == "3", event)
                    if idx == 1:
                        check(event["data"] == filtered, event)
                    else:
                        check(event.get("reason") == "FILTER_EXIT" and "data" not in event, event)
            count = request(after[3], "COUNT_RESULT", op="COUNT", rid="final", topic="quotes")
            check(count["count"] == "0", count)
        print("P09-A02 warm-cache permission swap PASS")
        fragment_bind(url, admin, fp, tokens[0])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        swap(Path(sys.argv[1]).resolve(), Path(work))
