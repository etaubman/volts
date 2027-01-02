"""Exercise the fixed SBE admission boundary against local disposable brokers."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time

from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from native_recovery import ROOT, SPEC, check, receive, request

FIXTURE = SPEC / "provisional"
LAYOUT = SPEC / "aapl.layout.json"
MANIFEST = FIXTURE / "quote.yaml"
PROTOCOL = "volts.sbe.v1"
CAPS = ["dx_extensions_v1", "sbe_fixed_v1"]


@contextmanager
def local(binary, enabled):
    # Always use loopback and an independent working directory. Never take a
    # production address, storage path, or credential from the caller.
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        port, admin = a.getsockname()[1], b.getsockname()[1]
    args = [binary, "--ws-bind", f"127.0.0.1:{port}", "--admin-bind", f"127.0.0.1:{admin}"]
    if enabled:
        args += ["--codec-registry", "--topic-manifest", MANIFEST, "--codec-layout", LAYOUT]
    print(f"broker {hashlib.sha256(binary.read_bytes()).hexdigest()} registry={enabled}")
    with tempfile.TemporaryDirectory() as work, tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(args, cwd=work, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(log.read().decode(errors="replace"))
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("broker startup")
            yield f"ws://127.0.0.1:{port}/v1/ws"
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def dial(url):
    return connect(url, subprotocols=[PROTOCOL], proxy=None, compression=None, close_timeout=3)


def hello(ws):
    return request(ws, "WELCOME", op="HELLO", rid="hello", versions=[1], capabilities=CAPS)


def decline(url, client, fingerprint):
    with dial(url) as ws:
        check(ws.subprotocol is None, ws.subprotocol)
        response = hello(ws)
        check("sbe_fixed_v1" not in response.get("extensions", {}), response)
    # Also verify the actual SDK refuses to send on this upgrade.
    env = os.environ.copy()
    env.pop("VOLTS_TEST_TOKEN", None)
    result = subprocess.run([client, url, "AAPL", fingerprint, "publish", "0"],
                            capture_output=True, timeout=20, text=True, env=env)
    check(result.returncode != 0 and "Protocol" in result.stderr, result.stderr)
    print("PASS unselected upgrade and Rust client downgrade refusal")


def publish(handle):
    frame = bytearray((FIXTURE / "publish.bin").read_bytes())
    struct.pack_into(">I", frame, 8, handle)
    return bytes(frame)


def admission(url, fingerprint):
    metadata = {"op": "BIND", "topic": "md.quotes", "rid": "b", "access": "write",
                "manifestHash": json.loads(LAYOUT.read_bytes())["manifestHash"]}
    with dial(url) as old:
        check(old.subprotocol == PROTOCOL, old.subprotocol)
        check(hello(old)["extensions"]["sbe_fixed_v1"]["version"] == 1, "missing profile")
        stale = request(old, "BOUND", **metadata, layoutHash=fingerprint)["topicHandle"]
    # An invented upgrade token cannot confer binary authority, even after
    # a valid text HELLO with the known capability and a real old handle.
    with connect(url, subprotocols=["flux.invented.v1"], proxy=None,
                 compression=None, close_timeout=3) as other:
        check(other.subprotocol is None, other.subprotocol)
        welcome = hello(other)
        check("sbe_fixed_v1" not in welcome.get("extensions", {}) and "native" not in welcome,
              welcome)
        other.send(publish(stale))
        try:
            raise AssertionError(receive(other, timeout=8))
        except ConnectionClosed as error:
            check(error.rcvd and error.rcvd.code == 1000, error)
        print("PASS P21-A03 invented upgrade has no binary authority")
    with dial(url) as ws:
        ws.send(publish(stale))
        try:
            raise AssertionError(receive(ws, timeout=5))
        except ConnectionClosed as error:
            check(error.rcvd and error.rcvd.code == 1000, error)
    with dial(url) as ws:
        hello(ws)
        err = request(ws, "ERROR", **metadata, layoutHash="0" * 64)
        check(err["code"] == "SCHEMA_MISMATCH" and "topicHandle" not in err, err)
        ws.send(publish(stale))
        check(receive(ws)["code"] == "INVALID_HANDLE", "unexpected handle after failed bind")
        fresh = request(ws, "BOUND", **metadata, layoutHash=fingerprint)["topicHandle"]
        check(fresh != stale, (fresh, stale))
        ws.send(publish(stale))
        check(receive(ws)["code"] == "INVALID_HANDLE", "stale handle accepted")
        ws.send(publish(fresh))
        ack = receive(ws)
        check(ack["op"] == "ACK" and ack["offset"] == "1" and not ack.get("duplicate"), ack)
    print("PASS pre-HELLO close, failed bind, stale handle, first offset 1")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--legacy", type=Path, help="archived pre-native broker executable")
    options = parser.parse_args()
    bins = options.bin_dir.resolve()
    candidate = bins / "volts-broker"
    checked = json.loads(subprocess.check_output([bins / "volts-layout", MANIFEST, LAYOUT]))
    for disabled in [candidate] + ([options.legacy.resolve()] if options.legacy else []):
        with local(disabled, False) as endpoint:
            decline(endpoint, bins / "examples/native_quote", checked["fingerprint"])
    with local(candidate, True) as endpoint:
        admission(endpoint, checked["fingerprint"])
