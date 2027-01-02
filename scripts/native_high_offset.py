"""P13-A01 with a synthetic high-offset checkpoint and real live commits.
Only writes inside a fresh TemporaryDirectory. Run from the repository root
after building the standard Java and Rust peers. Requires websockets.
"""
import hashlib
import json
from pathlib import Path
import runpy
import struct
import subprocess
import sys
import tempfile

from native_recovery import LAYOUT, MANIFEST, OPEN, SPEC, broker, check, frontier

trial = runpy.run_path("scripts/test-native-clients.py")["trial"]
crc = runpy.run_path(str(SPEC / "storage_vectors.py"))["crc"]
CUT = 2**53 + 1


def high_offset(bins, folder):
    binary = bins / "volts-broker"
    fp = json.loads(subprocess.check_output([bins / "volts-layout", MANIFEST, LAYOUT]))["fingerprint"]
    print("broker", hashlib.sha256(binary.read_bytes()).hexdigest(), "layout", fp)
    data = folder / "empty"
    with broker(binary, folder, "create", data, create=True):
        check(frontier(data) == (0, 0, 0), "expected empty journal")
    # Retain the existing catalog. Write an independent sparse-cut fixture for
    # this brand-new, closed, disposable store. It represents one deleted key.
    [wal] = data.rglob("*.wal")
    initial = wal.read_bytes()
    check(len(initial) == 68 and initial[:4] == b"VNWL", "expected one empty WAL")
    identity = initial[8:40]

    def header(tag, a, b=0, c=0):
        raw = struct.pack("<4sI32sQQQ", tag, 0x20002, identity, a, b, c)
        return raw + crc(raw)

    def record(offset, image, before):
        aux = struct.pack("<BBHI", 1, 1, 0, len(before)) + before
        fixed = struct.pack("<BBHIQQQ32sHHIIQ32s", 1 if image else 2, 1, 0, 116,
                            offset, offset - 1, 1_700_000_000_000_000_000 + offset,
                            identity, 4, 0, len(image), len(aux), 0, bytes(32))
        payload = fixed + b"ACME" + image + aux
        prefix = struct.pack("<4sI", b"VNR2", len(payload))
        raw = prefix + crc(prefix) + payload
        return raw + crc(raw)

    # Two retained cuts separated by the deletion. The previous cut and WAL
    # suffix provide a valid fallback. No producer ledger exists before the trial.
    for off, image in [(CUT - 1, OPEN), (CUT, b"")]:
        encoded = record(off, image, OPEN)
        cp = header(b"VNCP", off, 1, 16384) + encoded
        wal.with_name(f"state-{off:020}.cut").write_bytes(cp)
        print("synthetic checkpoint", off, hashlib.sha256(cp).hexdigest())
    wal.with_name(f"native-{CUT:020}.wal").write_bytes(header(b"VNWL", CUT) + record(CUT, b"", OPEN))
    wal.with_name(f"native-{CUT+1:020}.wal").write_bytes(header(b"VNWL", CUT + 1))
    wal.with_name("native.frontier").write_bytes(header(b"VNFR", CUT, CUT, CUT - 1))
    check(frontier(data) == (CUT, CUT, CUT - 1), "wrong starting cut")
    java = ["java", "-XX:TieredStopAtLevel=1", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
            "-cp", "target/java/*:target/sbe/*:target/sbe/classes:target/sbe/aapl/classes", "NativePeer"]
    rust = [bins / "examples/native_quote"]
    with broker(binary, folder, "high", data) as (url, _, _):
        pos = CUT
        for profile in ("SBE", "PROTOBUF", "FIXED"):
            for reader, writer in ((java, rust), (rust, java)):
                print(profile, "initial cut", pos, "live offsets", pos + 1, "through", pos + 4, flush=True)
                trial(reader, writer, url, profile, fp, pos)
                pos += 4
                check(frontier(data)[0] == pos, "incorrect durable progress")
    print("P13-A01 high-offset peer checks PASS", frontier(data))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        high_offset(Path(sys.argv[1]).resolve(), Path(work))
