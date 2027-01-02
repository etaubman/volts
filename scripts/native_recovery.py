#!/usr/bin/env python3
"""Crash and restore a private loopback broker using independent quote bytes.

Requires Python 3.11+ and websockets with its synchronous client. Every run
owns its child processes and a fresh output directory. Keep that directory
for the external ACK ledger, logs and both journal copies.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import secrets
import socket
import struct
import subprocess
import tempfile
import time

from websockets.sync.client import connect

ROOT = Path(__file__).resolve().parents[1]
BROKER = "volts-broker.exe" if os.name == "nt" else "volts-broker"
INSPECTOR = "volts-layout.exe" if os.name == "nt" else "volts-layout"
SPEC = ROOT / "spec/sbe/v1"
MANIFEST = SPEC / "quote-durable.yaml"
LAYOUT = SPEC / "quote-durable.layout.json"
OPEN = (SPEC / "quote.sbe").read_bytes()
FILLED = OPEN[:-1] + b"\x02"
PROTO = (SPEC / "quote.pb").read_bytes()
DOCUMENT = json.loads((SPEC / "quote.json").read_text())
PRODUCER_BASE = 2**53


def check(condition, evidence):
    if not condition:
        raise RuntimeError(f"unexpected result: {evidence!r}")


def inventory(directory):
    return {str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(directory.rglob("*")) if path.is_file()}


@contextmanager
def broker(binary, out, name, data, *, read_only=False, fault=None, auth=None,
           manifest=MANIFEST, layout=LAYOUT, refusal=None, trace=None, enable_protobuf=True,
           create=False, no_bind=False, checkpoint_every=70, segment_bytes=4096):
    with socket.socket() as ws, socket.socket() as admin:
        ws.bind(("127.0.0.1", 0))
        admin.bind(("127.0.0.1", 0))
        port, other = ws.getsockname()[1], admin.getsockname()[1]
    cmd = [binary, "--ws-bind", f"127.0.0.1:{port}", "--admin-bind", f"127.0.0.1:{other}",
           "--codec-registry", "--native-mixed", "--topic-manifest", manifest,
           "--codec-layout", layout, "--native-data-dir", data,
           "--checkpoint-every-commits", str(checkpoint_every), "--checkpoint-interval-secs", "0"]
    if create:
        cmd.append("--create-native-root")
    if no_bind:
        cmd.append("--native-no-bind")
    if enable_protobuf:
        cmd.append("--enable-protobuf")
    if read_only:
        cmd.append("--native-read-only")
    if auth:
        cmd.extend(["--auth-file", auth])
    if trace:
        # -D keeps the test broker as our direct child, including on a timeout.
        cmd = ["strace", "-D", "-f", "-T", "-o", trace, "-e", "trace=fsync",
               "-e", "inject=fsync:delay_enter=2s:when=1", *cmd]
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VOLTS_")}
    env.update(VOLTS_VOLATILE_RETENTION_ENTRIES="64", VOLTS_WAL_SEGMENT_BYTES=str(segment_bytes))
    if fault:
        env["VOLTS_FAILPOINT"] = fault
    with (out / f"{name}.log").open("xb") as log, subprocess.Popen(
            cmd, cwd=out, env=env, stdin=subprocess.DEVNULL, stdout=log,
            stderr=subprocess.STDOUT) as child:
        try:
            if refusal:
                check(child.wait(timeout=20) > 0, f"{name} should have refused startup")
                message = Path(log.name).read_text()
                check(refusal in message and "websocket listening" not in message, message)
                yield None
                return
            deadline = time.monotonic() + 20
            while True:
                check(child.poll() is None and time.monotonic() < deadline, f"{name} startup, see {log.name}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.03)
            yield f"ws://127.0.0.1:{port}/v1/ws", child, other
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)


def receive(ws, timeout=15):
    deadline = time.monotonic() + timeout
    while True:
        message = ws.recv(timeout=max(0, deadline - time.monotonic()))
        if isinstance(message, bytes):
            return message
        value = json.loads(message)
        if value.get("op") != "HEARTBEAT":
            return value


def request(ws, expected, **fields):
    ws.send(json.dumps(fields))
    answer = receive(ws)
    check(answer["op"] == expected and answer.get("rid") == fields.get("rid"), answer)
    return answer


@contextmanager
def peer(url, fingerprint, codec="sbe", access="publish", denied=False, token=None):
    protocol = f"flux.{codec}.v1"
    with connect(url, subprotocols=[protocol], compression=None, close_timeout=2) as ws:
        check(ws.subprotocol == protocol, ws.subprotocol)
        caps = [] if codec == "json" else ["codec_registry"]
        if access == "publish":
            caps.extend(["dx_extensions_v1", "strict_receipt"])
        hello = request(ws, "WELCOME", op="HELLO", rid="hello", client="crash-oracle",
                        versions=[1], capabilities=caps, token=token)
        if access == "publish" and not denied:
            check(hello.get("extensions", {}).get("strict_receipt") ==
                  {"version": 1, "floor": "DURABLE"}, hello)
        if codec == "json":
            yield ws, None
            return
        check(hello["native"] == {"protocol": protocol, "version": 1}, hello)
        bound = request(ws, "ERROR" if denied else "BOUND", op="BIND", rid="bind",
                        topic="quotes", generation=1, fingerprint=fingerprint, access=access)
        if denied:
            check(bound["code"] == "UNSUPPORTED", bound)
            yield ws, None
        else:
            check(bound["fingerprint"] == fingerprint and bound["journaled"] is True, bound)
            yield ws, bound["topicHandle"]


def frame(handle, seq, data, floor, expected=None):
    # Correlation and sequence exercise the first inexact JavaScript integer.
    rid = PRODUCER_BASE + seq
    meta = struct.pack(">BBBBHHQQ4s2s", 1, int(not data), floor, int(expected is not None),
                       4, 2, expected or 0, rid, b"ACME", b"p1")
    ext = struct.pack(">HH", 0x8051, len(meta)) + meta
    header = struct.pack(">IBBHIIQQQI", 44 + len(ext) + len(data), 1, 10, 0,
                         handle, 0, 0, 0, rid, len(ext))
    return header + ext + data


def publish(peer_info, seq, data, ledger, *, duplicate=False, error=None,
            floor=2, pending=None, expected=None):
    ws, handle = peer_info
    rid = PRODUCER_BASE + seq
    ws.send(frame(handle, seq, data, floor, expected))
    if pending:
        pending(ws)
    ack = receive(ws)
    print(json.dumps(ack, sort_keys=True), file=ledger, flush=True)
    check(ack["rid"] == str(rid), ack)
    if error:
        check(ack["op"] == "ERROR" and ack["code"] == error, ack)
        return
    levels = ["WRITTEN", "DURABLE"] if floor == 1 else ["DURABLE"]
    check(ack["op"] == "ACK" and ack["level"] == "APPLIED" and ack["achieved"] in levels
          and ack["offset"] == str(seq) and ack.get("duplicate", False) == duplicate, ack)
    return ack


def replay(url, fingerprint, after, cut, expected, codec="sbe"):
    with peer(url, fingerprint, codec, access="subscribe") as (ws, handle):
        sub = request(ws, "ERROR" if expected is None else "ACCEPTED",
                      op="SUBSCRIBE", rid="read", sid="replay", topicHandle=handle,
                      bookmark=str(after), where={"op": "eq", "field": "status", "value": "OPEN"})
        if expected is None:
            check(sub["code"] == "CURSOR_EXPIRED", sub)
            return
        start = receive(ws)
        check(start["op"] == "REPLAY_BEGIN" and start["cut"] == str(cut), start)
        for dseq, (offset, change) in enumerate(expected, 1):
            message = receive(ws)
            check(isinstance(message, bytes), message)
            header = struct.unpack_from(">IBBHIIQQQI", message)
            check(header == (len(message), 1, 20, 0, handle, sub["subHandle"], offset, 0, dseq, 28), header)
            ext = struct.unpack_from(">HHBBHQQ4s", message, 44)
            check(ext == (0x8051, 24, 1, change, 4, offset, sub["epoch"], b"ACME"), ext)
            body = PROTO if codec == "protobuf" else OPEN
            check(message[72:] == (body if change == 2 else b""), message)
        end = receive(ws)
        check(end["op"] == "REPLAY_END" and end["count"] == str(len(expected))
              and end["cut"] == str(cut), end)


def json_snapshot(url, cut):
    with peer(url, None, "json", access="subscribe") as (ws, _):
        request(ws, "ACCEPTED", op="SUBSCRIBE", rid="read", sid="snapshot", topic="quotes")
        begin, rows, end = receive(ws), receive(ws), receive(ws)
        check(begin["op"] == "SNAPSHOT_BEGIN" and begin["cut"] == {"0": str(cut)}, begin)
        check(rows["op"] == "ROWS" and rows["rows"] == [
            {"key": "ACME", "version": str(cut), "data": DOCUMENT}], rows)
        check(end["op"] == "SNAPSHOT_END" and end["count"] == "1", end)


def check_first_image(data, image):
    # The first WAL record follows the 68-byte segment header. Skip the
    # fixed record header and exclude the trailing checksum.
    # Rotation leaves an empty active segment beside the one holding the
    # first record, and directory order is arbitrary. Read the oldest
    # segment that holds records.
    segments = sorted(path for path in data.rglob("*.wal") if path.stat().st_size > 68)
    check(segments, "no native WAL segment holds records")
    raw = segments[0].read_bytes()
    check(raw[68 + 128:-4] == b"ACMEp1" + image, "wrong canonical image on disk")


def protobuf_primary(bins, binary, out):
    layout = out / "protobuf-primary.json"
    descriptor = json.loads(LAYOUT.read_text())
    descriptor["codecs"] = ["protobuf", "sbe"]
    layout.write_text(json.dumps(descriptor))
    fingerprint = json.loads(subprocess.check_output(
        [bins / INSPECTOR, MANIFEST, layout]))["fingerprint"]
    data = out / "protobuf-primary"
    with (out / "protobuf-observer.jsonl").open("x") as ledger:
        with broker(binary, out, "protobuf-write", data, create=True, layout=layout) as (url, child, _):
            with peer(url, fingerprint, "protobuf") as writer:
                publish(writer, 1, PROTO, ledger)
                child.kill()
        check_first_image(data, PROTO)
        before = inventory(data)
        with broker(binary, out, "missing-protobuf", data, layout=layout, read_only=True,
                    enable_protobuf=False, refusal="missing Protobuf reader"):
            pass
        check(inventory(data) == before, "missing decoder changed data")
        with broker(binary, out, "protobuf-retry", data, layout=layout) as (url, _, _):
            replay(url, fingerprint, 0, 1, [(1, 2)], codec="protobuf")
            replay(url, fingerprint, 0, 1, [(1, 2)])
            json_snapshot(url, 1)
            with peer(url, fingerprint) as writer:
                publish(writer, 1, OPEN, ledger, duplicate=True)
        check(inventory(data) == before, "SBE retry changed Protobuf ledger")



def activation(binary, out):
    data = out / "activation"
    with broker(binary, out, "no-create", data, refusal="native root"):
        pass
    check(not data.exists(), "implicit root creation")
    with broker(binary, out, "before-activation", data, create=True,
                fault="before_native_activation", refusal="BeforeNativeActivation"):
        pass
    check(not list(data.iterdir()), "unpublished catalog exposed")
    with broker(binary, out, "after-activation", data, create=True,
                fault="after_native_activation", refusal="AfterNativeActivation"):
        pass
    before = inventory(data)
    with broker(binary, out, "create-again", data, create=True, refusal="empty directory"):
        pass
    with broker(binary, out, "activated", data, read_only=True):
        check(frontier(data) == (0, 0, 0), frontier(data))
    check(inventory(data) == before, "reopening empty native root changed data")


def owner_faults(binary, out, source, fingerprint):
    # Hit each writer/ledger/ACK boundary with a conditional delete. The
    # external ledger separately records the command, failure and reconciliation.
    with (out / "conditional.jsonl").open("x") as ledger:
        for phase in ["after_native_write", "before_native_ledger",
                      "after_native_ledger", "before_native_ack"]:
            data = shutil.copytree(source, out / phase)
            print(json.dumps({"fault": phase, "command": "DELETE", "expectedVersion": 140,
                              "producer": "p1", "sequence": str(PRODUCER_BASE + 141)}),
                  file=ledger, flush=True)
            with broker(binary, out, phase, data, fault=phase) as (url, child, _):
                with peer(url, fingerprint) as writer:
                    publish(writer, 141, b"", ledger, expected=140, error="OUTCOME_UNKNOWN")
                    child.kill()
            synced = 140 if phase == "after_native_write" else 141
            check(frontier(data) == (synced, 140, 70), frontier(data))
            print(json.dumps({"frontier": frontier(data), "files": inventory(data)}),
                  file=ledger, flush=True)
            with broker(binary, out, phase + "-restart", data) as (url, _, _):
                with peer(url, fingerprint) as writer:
                    publish(writer, 141, b"", ledger, expected=140, duplicate=True)
                    publish(writer, 142, OPEN, ledger, expected=141)
                    publish(writer, 142, OPEN, ledger, expected=141, duplicate=True)
                replay(url, fingerprint, 140, 142, [(141, 3), (142, 2)])
                json_snapshot(url, 142)
                check(frontier(data)[0] == 142, frontier(data))


def withdrawal(binary, out, data):
    from websockets.exceptions import InvalidHandshake
    before = inventory(data)
    with broker(binary, out, "withdrawn", data, read_only=True, no_bind=True) as (url, _, _):
        for protocol in ["flux.sbe.v1", "flux.protobuf.v1", "volts.sbe.v1"]:
            try:
                with connect(url, subprotocols=[protocol], close_timeout=2) as ws:
                    check(ws.subprotocol is None, ws.subprotocol)
            except InvalidHandshake:
                pass
        json_snapshot(url, 140)
    check(inventory(data) == before, "withdrawn reader changed storage")


def negative_restarts(binary, out, data, fingerprint, ledger):
    # Keep the unmodified observer root and independent failed-start copies.
    wrong = out / "generation-2.json"
    descriptor = json.loads(LAYOUT.read_text())
    descriptor["generation"] += 1
    wrong.write_text(json.dumps(descriptor))
    before = inventory(data)
    with broker(binary, out, "wrong-layout", data, layout=wrong, refusal="native root"):
        pass
    check(inventory(data) == before, "wrong layout changed data")
    damaged = shutil.copytree(data, out / "damaged")
    wal = min(damaged.rglob("*.wal"))
    content = bytearray(wal.read_bytes())
    check(content[:4] == b"VNWL" and content[68:72] == b"VNR2", "unexpected WAL")
    content[68 + 128] ^= 1
    wal.write_bytes(content)
    broken = inventory(damaged)
    with broker(binary, out, "bad-checksum", damaged, refusal="native record checksum mismatch"):
        pass
    check(inventory(damaged) == broken, "middle corruption was discarded")
    with broker(binary, out, "rejected", data, fault="before_append") as (url, _, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 141, FILLED, ledger, error="NO_SPACE")
        json_snapshot(url, 140)
    check(inventory(data) == before, "rejected append changed data")
    tail = shutil.copytree(data, out / "partial")
    with max(tail.rglob("*.wal")).open("ab") as active:
        active.write(b"VNR2\x7f")
    torn = inventory(tail)
    with broker(binary, out, "partial-reader", tail, read_only=True) as (url, _, _):
        json_snapshot(url, 140)
    check(inventory(tail) == torn, "read-only restart changed incomplete tail")
    with broker(binary, out, "repair", tail) as (url, _, _):
        json_snapshot(url, 140)
    check(inventory(tail) == before, "partial record repair did not restore exact bytes")


def frontier(data):
    raw = (data / "topic-00000/native.frontier").read_bytes()
    check(len(raw) == 68 and raw[:4] == b"VNFR", "corrupt native frontier")
    return struct.unpack_from("<QQQ", raw, 40)


def block_fsync(binary, out, source, fingerprint, ledger):
    data = shutil.copytree(source, out / "barrier")
    trace = out / "fsync.trace"

    def pending(ws):
        try:
            answer = receive(ws, timeout=0.5)
        except TimeoutError:
            check(frontier(data) == (140, 140, 70), frontier(data))
            return
        raise RuntimeError(f"early receipt while fsync was held: {answer!r}")

    with broker(binary, out, "barrier", data, trace=trace) as (url, _, _):
        with peer(url, fingerprint) as ordinary, peer(url, fingerprint) as strict:
            first = publish(ordinary, 141, FILLED, ledger, floor=1)
            check(first["achieved"] == "WRITTEN", first)
            publish(strict, 142, OPEN, ledger, pending=pending)
            check(frontier(data) == (142, 140, 70), frontier(data))
    check("(DELAYED)" in trace.read_text(), "fsync delay not injected")


def background_error(binary, out, source, fingerprint, ledger):
    data = shutil.copytree(source, out / "unsynced")
    with broker(binary, out, "unsynced", data, fault="before_sync") as (url, _, port):
        with peer(url, fingerprint) as writer:
            ack = publish(writer, 141, FILLED, ledger, floor=1)
            check(ack["achieved"] == "WRITTEN", ack)
            deadline = time.monotonic() + 15
            while True:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
                try:
                    conn.request("GET", "/admin/v1/stats?topic=quotes")
                    response = conn.getresponse()
                    check(response.status == 200, "stats failed")
                    stats = json.loads(response.read())["topics"][0]
                finally:
                    conn.close()
                journal = stats["journal"]
                if journal["fenced"]:
                    break
                check(time.monotonic() < deadline, journal)
                time.sleep(0.05)
            check(journal["written"] == 141 and journal["synced"] == 140, journal)
            check(frontier(data) == (140, 140, 70), frontier(data))
            publish(writer, 141, FILLED, ledger, error="OUTCOME_UNKNOWN")
    with broker(binary, out, "unsynced-retry", data) as (url, _, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 141, FILLED, ledger, duplicate=True)
            check(frontier(data) == (141, 140, 70), frontier(data))


def maintenance(binary, out, data, fingerprint, ledger):
    with broker(binary, out, "maintenance", data) as (url, child, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 142, OPEN, ledger, floor=1)
        deadline = time.monotonic() + 15
        while frontier(data)[0] < 142:
            check(child.poll() is None and time.monotonic() < deadline, frontier(data))
            time.sleep(0.05)
        check(frontier(data) == (142, 140, 70), frontier(data))
        child.terminate()
        check(child.wait(timeout=20) == 0, "graceful shutdown failed")
    check(frontier(data) == (142, 142, 140), frontier(data))
    with broker(binary, out, "final", data, read_only=True) as (url, _, _):
        json_snapshot(url, 142)
        replay(url, fingerprint, 140, 142, [(141, 4), (142, 2)])



def replay_barrier(binary, out, fingerprint):
    n = 4096
    data = out / "revoked-replay"
    tokens = [secrets.token_hex(32) for _ in range(2)]
    seed = out / "replay-principals.json"
    seed.write_text(json.dumps({"principals": [
        {"id": principal, "tenant": "pilot", "roles": [role], "topics": ["quotes", "other"],
         "tokenSha256": [hashlib.sha256(token.encode()).hexdigest()]}
        for token, principal, role in zip(tokens, ("viewer", "desk"), ("reader", "writer"))]}))
    with (out / "replay-acks.jsonl").open("x") as ledger, broker(
            binary, out, "auth-barrier", data, auth=seed, create=True,
            checkpoint_every=0, segment_bytes=4 << 20) as (url, _, admin):
        with peer(url, fingerprint, token=tokens[1]) as (ws, handle):
            for start in range(1, n + 1, 64):
                batch = range(start, start + 64)
                for i in batch:
                    ws.send(frame(handle, i, OPEN, 2 if i == n else 1))
                for i in batch:
                    ack = receive(ws)
                    print(json.dumps(ack, sort_keys=True), file=ledger)
                    check(ack["op"] == "ACK" and ack["offset"] == str(i)
                          and ack["rid"] == str(PRODUCER_BASE + i)
                          and ack["achieved"] == ("DURABLE" if i == n else "WRITTEN"), ack)
            ledger.flush()
        with peer(url, fingerprint, access="subscribe", token=tokens[0]) as (ws, handle):
            conn = http.client.HTTPConnection("127.0.0.1", admin, timeout=15)
            conn.connect()
            try:
                request(ws, "ACCEPTED", op="SUBSCRIBE", rid="read", sid="stream",
                        topicHandle=handle, bookmark="0")
                start = receive(ws)
                check(start["op"] == "REPLAY_BEGIN" and start["cut"] == str(n), start)
                first = receive(ws)
                check(isinstance(first, bytes) and first[72:] == OPEN, first)
                body = json.dumps({"kind": "topic", "principal": "viewer", "topic": "quotes"})
                conn.request("POST", "/admin/v1/auth/revoke", body, {"Content-Type": "application/json"})
                response = conn.getresponse()
                result = json.loads(response.read())
                check(response.status == 200 and result["enforced"] and result["sessionsPending"] == 0, result)
            finally:
                conn.close()
            # Frames written before the in-stream barrier may be buffered by TCP.
            received = 1
            while isinstance(item := receive(ws), bytes):
                received += 1
                check(struct.unpack_from(">Q", item, 16)[0] == received and item[72:] == OPEN, received)
            check(item.get("code") == "AUTH_REVOKED" and item["sid"] == "stream"
                  and item["revision"] == result["revision"] and received < n, (received, item))
            with peer(url, fingerprint, token=tokens[1]) as writer:
                publish(writer, n + 1, FILLED, ledger)
            denial = request(ws, "ERROR", op="BIND", rid="bind-again", topic="quotes",
                             generation=1, fingerprint=fingerprint, access="subscribe")
            check(denial["code"] == "DENIED", denial)
            request(ws, "PONG", op="PING", rid="still-connected")
            (out / "barrier-result.json").write_text(json.dumps({
                "cut": n, "beforeBarrier": received, "revocation": item,
                "afterBarrier": 0, "postBarrierCommittedOffset": n + 1,
                "rebind": denial["code"], "session": "PONG"}))


def revocation(binary, out, fingerprint, ledger):
    # Persist only fingerprints in the temporary seed and in the audit logs.
    tokens = [secrets.token_hex(32) for _ in range(2)]
    hashes = [hashlib.sha256(t.encode()).hexdigest() for t in tokens]
    seed = out / "principals.json"
    seed.write_text(json.dumps({"principals": [{"id": "owner", "tenant": "pilot",
                    "roles": ["reader", "writer"], "topics": ["quotes"], "tokenSha256": hashes}]}))
    data = out / "protected"
    with broker(binary, out, "auth", data, create=True, auth=seed) as (url, _, admin):
        with peer(url, fingerprint, token=tokens[0]) as writer:
            publish(writer, 1, OPEN, ledger)
        conn = http.client.HTTPConnection("127.0.0.1", admin, timeout=10)
        try:
            body = json.dumps({"kind": "token", "tokenSha256": hashes[0]})
            conn.request("POST", "/admin/v1/auth/revoke", body, {"Content-Type": "application/json"})
            result = conn.getresponse()
            check(result.status == 200 and json.loads(result.read())["enforced"], "revocation incomplete")
        finally:
            conn.close()
    state = (data / "auth_state.json").read_text()
    check(not any(t in state for t in tokens), "raw credentials persisted")
    before = inventory(data)
    with broker(binary, out, "auth-reader", data, read_only=True, auth=seed) as (url, _, _):
        with connect(url, subprotocols=["flux.sbe.v1"], close_timeout=2) as ws:
            denial = request(ws, "ERROR", op="HELLO", rid="hello", versions=[1], client="crash-oracle",
                             capabilities=["codec_registry"], token=tokens[0])
            check(denial["code"] == "AUTH_FAILED" and denial["reason"] == "token_revoked", denial)
        with peer(url, fingerprint, access="subscribe", token=tokens[1]):
            pass
    check(inventory(data) == before, "read-only authorization restart changed storage")


def run(bins, binary, out, ledger, graceful, auth, hold):
    fingerprint = json.loads(subprocess.check_output(
        [bins / INSPECTOR, MANIFEST, LAYOUT]))["fingerprint"]
    activation(binary, out)
    protobuf_primary(bins, binary, out)
    data = out / "primary"
    with broker(binary, out, "insert", data, create=True) as (url, child, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 1, OPEN, ledger)
            child.kill()
    check_first_image(data, OPEN)
    with broker(binary, out, "restart", data) as (url, child, _):
        replay(url, fingerprint, 0, 1, [(1, 2)])
        json_snapshot(url, 1)
        with peer(url, fingerprint, "protobuf") as writer:
            publish(writer, 1, PROTO, ledger, duplicate=True)
        with peer(url, fingerprint) as writer:
            publish(writer, 1, FILLED, ledger, error="SEQUENCE_CONFLICT")
            for seq in range(2, 71):
                body = {68: OPEN, 69: b"", 70: OPEN}.get(seq, FILLED)
                publish(writer, seq, body, ledger)
            # With 64 retained in memory, the first visible event is a disk
            # exit whose preimage precedes the requested bookmark.
            replay(url, fingerprint, 1, 70, [(2, 4), (68, 2), (69, 3), (70, 2)])
            for seq in range(71, 141):
                publish(writer, seq, {139: b"", 140: OPEN}.get(seq, FILLED), ledger)
            child.kill()
    check(not list(data.rglob("native-00000000000000000001.wal")), "old segment retained")
    check(len(list(data.rglob("*.cut"))) == 2, "missing fallback cut")
    restore = shutil.copytree(data, out / "restored")
    before = inventory(data)
    with broker(binary, out, "reader", restore, read_only=True) as (url, _, _):
        with peer(url, fingerprint, denied=True):
            pass
        replay(url, fingerprint, 1, 140, None)
        replay(url, fingerprint, 70, 140, [(71, 4), (140, 2)])
        json_snapshot(url, 140)
    check(inventory(restore) == before, "reader-only restore modified data")
    negative_restarts(binary, out, data, fingerprint, ledger)
    withdrawal(binary, out, data)
    owner_faults(binary, out, data, fingerprint)
    if hold:
        block_fsync(binary, out, data, fingerprint, ledger)
    with broker(binary, out, "sync-error", restore, fault="after_sync") as (url, _, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 1, OPEN, ledger, duplicate=True)
            publish(writer, 141, FILLED, ledger, error="OUTCOME_UNKNOWN")
    with broker(binary, out, "reconcile", restore) as (url, _, _):
        with peer(url, fingerprint) as writer:
            publish(writer, 141, FILLED, ledger, duplicate=True)
        replay(url, fingerprint, 140, 141, [(141, 4)])
    if auth:
        revocation(binary, out, fingerprint, ledger)
        replay_barrier(binary, out, fingerprint)
    if graceful:
        background_error(binary, out, data, fingerprint, ledger)
        maintenance(binary, out, restore, fingerprint, ledger)
    print(json.dumps({"result": "PASS", "fingerprint": fingerprint,
                      "recoveredOffset": 142 if graceful else 141,
                      "binary": hashlib.sha256(binary.read_bytes()).hexdigest(),
                      "evidence": str(out)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--auth", action="store_true",
                        help="also verify revocation across a protected native restart")
    parser.add_argument("--graceful", action="store_true",
                        help="also check periodic sync and shutdown checkpoint on SIGTERM")
    parser.add_argument("--block-fsync", action="store_true",
                        help="hold the first fsync on Linux with strace and check two sessions")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=args.out) as temp, (args.out / "observer.jsonl").open("x") as observer:
        # Use the identical image for every launch, even during a local build.
        binary = shutil.copy2(args.bin_dir / BROKER, Path(temp) / BROKER)
        run(args.bin_dir.resolve(), binary.resolve(), args.out.resolve(), observer,
            args.graceful, args.auth, args.block_fsync)
