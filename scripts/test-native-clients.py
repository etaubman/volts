"""Check WS and WSS parity and run the generated Java peer against the Rust SDK."""
import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import selectors
import socket
import ssl
import struct
import subprocess
import tempfile
import time
import threading

from websockets.sync.client import ClientConnection, connect
from native_recovery import (DOCUMENT, LAYOUT, MANIFEST, OPEN, PROTO, SPEC, check,
                             peer, receive, request)

AAPL_MANIFEST = SPEC / "provisional/quote.yaml"
AAPL_LAYOUT = SPEC / "aapl.layout.json"


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def trial(reader, writer, url, protocol, fingerprint, offset):
    args = [url, protocol, fingerprint]
    env = {k: v for k, v in os.environ.items() if k != "VOLTS_TEST_TOKEN"}
    read_env = dict(env, VOLTS_TEST_TOKEN="test-read") if protocol == "AAPL" else env
    write_env = dict(env, VOLTS_TEST_TOKEN="test-write") if protocol == "AAPL" else env
    sub = subprocess.Popen([*reader, *args, "subscribe", str(offset)],
                           stdout=subprocess.PIPE, text=True, env=read_env)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(sub.stdout, selectors.EVENT_READ)
            if not selector.select(30) or sub.stdout.readline().strip() != "READY":
                raise RuntimeError("Reader failed before snapshot")
        subprocess.run([*writer, *args, "publish", str(offset)], timeout=30, check=True, env=write_env)
        output, _ = sub.communicate(timeout=30)
        if sub.returncode:
            raise RuntimeError(f"Reader failed: {output}")
        print(output.strip(), flush=True)
    finally:
        stop(sub)


def lost_receipt(java, url, fingerprint):
    with peer(url, fingerprint, access="subscribe") as (observer, sub):
        request(observer, "ACCEPTED", op="SUBSCRIBE", rid="watch", sid="watch",
                topicHandle=sub, mode="live")
        with peer(url, fingerprint) as (publisher, handle):
            wire = bytearray((SPEC / "vectors/publish.bin").read_bytes())
            struct.pack_into(">I", wire, 8, handle)
            publisher.send(bytes(wire))
            # Independently observe the committed offset, then abandon the
            # publishing connection without reading its receipt.
            row = receive(observer)
            if not isinstance(row, bytes) or struct.unpack_from(">Q", row, 16)[0] != 1:
                raise RuntimeError("Lost-receipt publication was never observed")
        subprocess.run([*java, url, "PROTOBUF", fingerprint, "recover", "0"],
                       timeout=30, check=True)
        removal = receive(observer)
        if not isinstance(removal, bytes) or removal[49] != 3 or struct.unpack_from(">Q", removal, 16)[0] != 2:
            raise RuntimeError("Duplicate notification or wrong delete after reconciliation")


@contextmanager
def broker(folder, bin_dir, *, tls=False, authenticated=False, aapl=False):
    """Use a fresh private root and ephemeral ports for each transport."""
    with socket.socket() as ws_socket, socket.socket() as admin_socket:
        ws_socket.bind(("127.0.0.1", 0))
        admin_socket.bind(("127.0.0.1", 0))
        port = ws_socket.getsockname()[1]
        admin = admin_socket.getsockname()[1]
    args = [
        bin_dir / "volts-broker", "--ws-bind", f"127.0.0.1:{port}",
        "--admin-bind", f"127.0.0.1:{admin}", "--codec-registry", "--enable-protobuf",
        "--topic-manifest", AAPL_MANIFEST if aapl else MANIFEST,
        "--codec-layout", AAPL_LAYOUT if aapl else LAYOUT,
    ]
    topic = "md.quotes" if aapl else "quotes"
    if not aapl:
        args += ["--native-mixed", "--create-native-root", "--native-data-dir", folder / "native"]
    context = None
    if tls:
        cert, key = folder / "cert.pem", folder / "key.pem"
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
            "-nodes", "-days", "1", "-subj", "/CN=localhost",
            "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", cert,
        ], check=True)
        context = ssl.create_default_context(cafile=str(cert))
        args += ["--tls-cert", cert, "--tls-key", key]
    if authenticated:
        auth = folder / "auth.json"
        auth.write_text(json.dumps({"principals": [
            {"id": "reader", "tenant": "desk", "roles": ["reader"],
             "topics": [topic], "tokens": ["test-read"]},
            {"id": "writer", "tenant": "desk", "roles": ["reader", "writer"],
             "topics": [topic], "tokens": ["test-write"]},
        ]}))
        args += ["--auth-file", auth]
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VOLTS_")}
    log = folder / "broker.log"
    with log.open("wb") as output:
        proc = subprocess.Popen(args, env=env, stdout=output, stderr=subprocess.STDOUT)
    try:
        for _ in range(200):
            if proc.poll() is not None:
                raise RuntimeError(f"Broker exited with status {proc.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("Broker failed to open listener")
        yield f"{'wss' if tls else 'ws'}://127.0.0.1:{port}/v1/ws", context
    except Exception:
        print(log.read_text())
        raise
    finally:
        stop(proc)


class UpgradeFirst(ClientConnection):
    """Serialize the initial HTTP write and TLS read in the synchronous peer.

    The library normally starts a receive thread before it sends the upgrade.
    TLS 1.3 session tickets can arrive at that point. Never race an SSL read
    against the first request on the same SSLSocket. No retries are performed.
    """
    def __init__(self, *args, **kwargs):
        self.written = threading.Event()
        super().__init__(*args, **kwargs)

    def send_data(self):
        try:
            super().send_data()
        finally:
            self.written.set()

    def recv_events(self):
        self.written.wait(5)
        super().recv_events()


def transport_trace(url, context, fingerprint):
    """Verify the same denied binds, rows, controls and receipts on WS and WSS."""
    with ExitStack() as connections:
        handshakes = []

        def dial(codec):
            started = time.monotonic_ns()
            protocol = f"flux.{codec}.v1" if codec else None
            ws = connections.enter_context(connect(
                url, subprotocols=[protocol] if protocol else None, ssl=context,
                compression=None, close_timeout=2, proxy=None, create_connection=UpgradeFirst))
            check(ws.subprotocol == protocol, ws.subprotocol)
            handshakes.append(time.monotonic_ns() - started)
            return ws

        def hello(codec, token):
            ws = dial(codec)
            welcome = request(ws, "WELCOME", op="HELLO", rid="hello", versions=[1],
                              token=token, capabilities=["codec_registry", "strict_receipt"])
            if codec in ("sbe", "protobuf"):
                check(welcome["native"] == {"protocol": ws.subprotocol, "version": 1}, welcome)
            else:
                check("native" not in welcome, welcome)
            return ws

        def bind(ws, access, expected="BOUND"):
            return request(ws, expected, op="BIND", rid="bind", topic="quotes", generation=1,
                           fingerprint=fingerprint, access=access)

        # A self-signed server must be rejected without the local certificate.
        if context:
            try:
                with connect(url, ssl=ssl.create_default_context(), proxy=None):
                    raise RuntimeError("Unexpected trust of the temporary certificate")
            except ssl.SSLCertVerificationError:
                pass
        denied = request(dial("sbe"), "ERROR", op="HELLO", rid="auth", versions=[1], token="invalid")
        check(denied["code"] == "AUTH_FAILED" and "native" not in denied, denied)
        denied = bind(hello("protobuf", "test-read"), "publish", "ERROR")
        check(denied["code"] == "DENIED" and "fingerprint" not in denied, denied)

        readers = []
        for codec in ("sbe", "protobuf", "json", None):
            ws = hello(codec, "test-read")
            native = codec in ("sbe", "protobuf")
            topic = {"topicHandle": bind(ws, "subscribe")["topicHandle"]} if native else {"topic": "quotes"}
            sub = request(ws, "ACCEPTED", op="SUBSCRIBE", rid="sub", sid="s", mode="live", **topic)
            readers.append((ws, codec, topic, sub))

        # Q16-03. The application bytes are complete but the WebSocket message
        # isn't. A PING must still be answered and CLOSE must discard the
        # unfinished message. The first real write below must obtain offset 1.
        abandoned = hello("sbe", "test-write")
        partial = bytearray((SPEC / "vectors/publish.bin").read_bytes())
        struct.pack_into(">I", partial, 8, bind(abandoned, "publish")["topicHandle"])
        struct.pack_into(">QQ", partial, 56, 0, 99)
        with abandoned.send_context():
            abandoned.protocol.send_binary(bytes(partial), fin=False)
        check(abandoned.ping(b"incomplete").wait(5), "missing pong during fragmentation")
        abandoned.close()
        check(abandoned.close_code in (1000, 1005), abandoned.close_code)

        trace = []
        transfers = []
        for seq, (codec, body) in enumerate([("sbe", OPEN), ("protobuf", PROTO), ("json", None)], 1):
            ws = hello(codec, "test-write")
            if body is None:
                started = time.monotonic_ns()
                ack = request(ws, "ACK", op="PUBLISH", rid=str(seq), topic="quotes",
                              key="ACME", data=DOCUMENT, receipt="DURABLE")
            else:
                wire = bytearray((SPEC / "vectors/publish.bin").read_bytes()[:78] + body)
                struct.pack_into(">I", wire, 0, len(wire))
                struct.pack_into(">I", wire, 8, bind(ws, "publish")["topicHandle"])
                struct.pack_into(">Q", wire, 32, seq)
                struct.pack_into(">QQ", wire, 56, seq - 1, seq)
                # Fragment the WebSocket message across the extension-length word.
                started = time.monotonic_ns()
                ws.send([wire[:42], wire[42:]])
                ack = receive(ws)
            check(ack["op"] == "ACK" and ack["rid"] == str(seq) and ack["offset"] == str(seq)
                  and ack["level"] == "APPLIED" and ack["achieved"] == "DURABLE", ack)
            trace.append(ack)
            for reader, profile, topic, sub in readers:
                row = receive(reader)
                if profile in ("sbe", "protobuf"):
                    expected = OPEN if profile == "sbe" else PROTO
                    check(isinstance(row, bytes) and row[72:] == expected, row)
                    check(struct.unpack_from(">IBBHIIQQQI", row) == (
                        len(row), 1, 20, 0, topic["topicHandle"], sub["subHandle"], seq, 0, seq, 28), row)
                    check(struct.unpack_from(">HHBBHQQ4s", row, 44) == (
                        0x8051, 24, 1, 2, 4, seq, sub["epoch"], b"ACME"), row)
                else:
                    check(row["op"] == "UPSERT" and row["data"] == DOCUMENT
                          and row["offset"] == row["version"] == row["dseq"] == str(seq), row)
                trace.append(row)
            transfers.append(time.monotonic_ns() - started)
        print(json.dumps({"transport": "wss" if context else "ws", "handshakeNs": handshakes,
                          "sendToLastReaderNs": transfers, "receipts": len(transfers),
                          "deliveries": len(trace) - len(transfers), "abandonedMessages": 1}))
        return trace


def fixed_trace(url, context, fingerprint):
    """Exercise every supplied wire vector against an authenticated md.quotes owner."""
    layout = json.loads(AAPL_LAYOUT.read_text())
    vectors = json.loads((SPEC / "provisional/vectors.json").read_text())["vectors"]
    expected = (SPEC / "provisional/quote.sbe").read_bytes()
    bad_bodies = {"bad-key", "bad-schema", "bad-version", "bad-block", "padding",
                  "short-body", "reserved-price", "reserved-time"}
    with ExitStack() as sockets:
        def bind(access, token):
            ws = sockets.enter_context(connect(url, subprotocols=["volts.sbe.v1"], ssl=context,
                                               compression=None, close_timeout=2, proxy=None, create_connection=UpgradeFirst))
            check(ws.subprotocol == "volts.sbe.v1", ws.subprotocol)
            welcome = request(ws, "WELCOME", op="HELLO", rid="h", versions=[1], token=token,
                              capabilities=["dx_extensions_v1", "sbe_fixed_v1"])
            check(welcome["extensions"]["sbe_fixed_v1"]["version"] == 1, welcome)
            bound = request(ws, "BOUND", op="BIND", rid="b", access=access, topic="md.quotes",
                            manifestHash=layout["manifestHash"], layoutHash=fingerprint)
            check((bound["schemaId"], bound["templateId"], bound["version"], bound["blockLength"])
                  == (71, 1, 0, 32), bound)
            return ws, bound["topicHandle"]

        reader, read_handle = bind("read", "test-read")
        sub = request(reader, "SUB_BOUND", op="SUBSCRIBE", rid="s", sid="s",
                      mode="live", topicHandle=read_handle)
        writer, write_handle = bind("write", "test-write")
        trace = []
        # Process all refusals before the first accepted write to detect a
        # mutation through an unexpected offset or pending delivery.
        accepted = ("replace", "delete", "skip-optional")
        for case in sorted(vectors, key=lambda v: v["id"] in accepted):
            kind = case["id"]
            frame = bytearray.fromhex(case["hex"])
            struct.pack_into(">I", frame, 8, write_handle)
            writer.send(bytes(frame))
            answer = receive(writer)
            trace.append(answer)
            if kind not in accepted:
                code = "BAD_SCHEMA" if kind in bad_bodies else "INVALID_FRAME"
                if kind == "conditional-producer":
                    code = "UNSUPPORTED"  # Strict receipt requires a durable binding.
                check(answer["op"] == "ERROR" and answer["code"] == code, (kind, answer))
                continue
            seq = accepted.index(kind) + 1
            check(answer["op"] == "ACK" and answer["level"] == "APPLIED"
                  and answer["rid"] == "42" and answer["offset"] == str(seq), (kind, answer))
            row = receive(reader)
            check(isinstance(row, bytes), row)
            source = "remove" if kind == "delete" else "upsert"
            sample = bytearray.fromhex(next(v["hex"] for v in vectors if v["id"] == source))
            timestamp = struct.unpack_from(">Q", row, 24)[0]
            check(timestamp > 0 and row[78:] == (b"" if kind == "delete" else expected), row)
            struct.pack_into(">IIQQ", sample, 8, read_handle, sub["subHandle"], seq, timestamp)
            struct.pack_into(">IQQ", sample, 58, sub["epoch"], seq, seq - 1)
            check(row == sample, (kind, row, sample))
        check(len(trace) == 28, len(trace))
        return trace


def parity(bin_dir, fingerprint, aapl_hash):
    traces = []
    fixed = []
    for tls in (False, True):
        with tempfile.TemporaryDirectory(dir="target") as folder:
            with broker(Path(folder), bin_dir, tls=tls, authenticated=True) as (url, context):
                traces.append(transport_trace(url, context, fingerprint))
        with tempfile.TemporaryDirectory(dir="target") as folder:
            with broker(Path(folder), bin_dir, tls=tls, authenticated=True, aapl=True) as (url, context):
                fixed.append(fixed_trace(url, context, aapl_hash))
    check(fixed[0] == fixed[1], "AAPL plain and TLS traces differ")
    print("Authenticated WS / WSS passed all 28 supplied volts.sbe.v1 vectors", flush=True)
    check(traces[0] == traces[1], "plain and TLS traces differ")
    print("WS / WSS parity passed for authenticated SBE, Protobuf, explicit JSON and no-offer JSON", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tls-only", action="store_true", help="run just the Python WS / WSS parity check")
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"),
                        help="directory containing the broker, layout tool and examples/native_quote")
    args = parser.parse_args()
    bin_dir = args.bin_dir.resolve()
    identity = subprocess.check_output([bin_dir / "volts-layout", MANIFEST, LAYOUT])
    fingerprint = json.loads(identity)["fingerprint"]
    identity = subprocess.check_output([bin_dir / "volts-layout", AAPL_MANIFEST, AAPL_LAYOUT])
    aapl_hash = json.loads(identity)["fingerprint"]
    parity(bin_dir, fingerprint, aapl_hash)
    if args.tls_only:
        return
    java = ["java", "-XX:TieredStopAtLevel=1", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
            "-cp", "target/java/*:target/sbe/*:target/sbe/classes:target/sbe/aapl/classes", "NativePeer"]
    rust = [bin_dir / "examples/native_quote"]
    subprocess.run(java, timeout=30, check=True)
    with tempfile.TemporaryDirectory(dir="target") as folder:
        with broker(Path(folder), bin_dir, authenticated=True, aapl=True) as (url, _):
            for i, (reader, writer) in enumerate(((java, rust), (rust, java))):
                trial(reader, writer, url, "AAPL", aapl_hash, i * 4)
    with tempfile.TemporaryDirectory(dir="target") as folder:
        with broker(Path(folder), bin_dir) as (url, _):
            lost_receipt(java, url, fingerprint)
            offset = 2
            for protocol in ("SBE", "PROTOBUF", "FIXED"):
                for reader, writer in ((java, rust), (rust, java)):
                    trial(reader, writer, url, protocol, fingerprint, offset)
                    offset += 4
    # The JDK client also supports direct WSS. Use a disposable trust store
    # scoped to the test JVMs and leave global certificate settings alone.
    with tempfile.TemporaryDirectory(dir="target") as directory:
        folder = Path(directory)
        with broker(folder, bin_dir, tls=True) as (url, _):
            trust = folder / "trust.p12"
            subprocess.run(["keytool", "-importcert", "-noprompt", "-alias", "loopback",
                            "-file", folder / "cert.pem", "-keystore", trust,
                            "-storetype", "PKCS12", "-storepass", "temporary"], check=True)
            secure = ["java", f"-Djavax.net.ssl.trustStore={trust}",
                      "-Djavax.net.ssl.trustStorePassword=temporary", *java[1:]]
            for i, protocol in enumerate(("SBE", "PROTOBUF", "FIXED")):
                trial(secure, secure, url, protocol, fingerprint, i * 4)
                print(f"Generated Java WSS {protocol} passed", flush=True)


if __name__ == "__main__":
    main()
