"""Standalone native WAL v2 vectors. Only the Python standard library is needed."""
import hashlib
import json
import struct
import sys
from pathlib import Path

root = Path(__file__).parent
quote = (root / "quote.sbe").read_bytes()
version = 0x00020002
identity = "sbe-v1:quotes:1:42:1"
catalog = {"format": "volts-native", "version": version, "minimumReader": version,
           "role": "single", "identity": identity}
fingerprint = hashlib.sha256(json.dumps(catalog, separators=(",", ":")).encode()).digest()


def crc(data):
    result = 0xffffffff
    for byte in data:
        result ^= byte
        for _ in range(8):
            result = (result >> 1) ^ (0x82f63b78 if result & 1 else 0)
    return struct.pack("<I", result ^ 0xffffffff)


def header(tag, x=0, y=0, z=0):
    fields = struct.pack("<4sI32sQQQ", tag, version, fingerprint, x, y, z)
    return fields + crc(fields)


def record(offset, body, before):
    aux = struct.pack("<BBHI", 1, 1, 0, len(before)) + before if before else b""
    fields = struct.pack("<BBHIQQQ32sHHIIQ32s", 1 if body else 2, 1, 1, 116,
                         offset, offset - 1, 1_700_000_000_000_000_000 + offset,
                         fingerprint, 4, 2, len(body), len(aux), 2**53 + offset,
                         bytes([offset]) * 32)
    assert len(fields) == 116
    payload = fields + b"ACMEp1" + body + aux
    prefix = struct.pack("<4sI", b"VNR2", len(payload))
    contents = prefix + crc(prefix) + payload
    return contents + crc(contents)


records = record(1, quote, b"") + record(2, b"", quote)
artifacts = {"native-wal.bin": header(b"VNWL", 1) + records,
             "native-checkpoint.bin": header(b"VNCP", 2, 2, 16384) + records,
             "native-frontier.bin": header(b"VNFR", 2, 2)}
for name, data in artifacts.items():
    path = root / "vectors" / name
    if sys.argv[1:] == ["--write"]:
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(data)
    elif path.read_bytes() != data:
        sys.exit(f"{path} differs from independent encoding")
