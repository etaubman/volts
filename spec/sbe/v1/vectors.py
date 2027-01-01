"""Independent Python encoder for the quote and its broker envelopes."""
import struct
import sys
from pathlib import Path

root = Path(__file__).parent
offset = 2**53 + 1
quote = struct.pack("<HHHH16sqQqB", 41, 1, 42, 1, b"ACME", 1234500,
                    9007199254740993, 1710000000123456789, 1)


def frame(command, sub, pos, correlation, meta, body):
    ext = struct.pack(">HH", 0x8051, len(meta)) + meta
    return struct.pack(">IBBHIIQQQI", 44 + len(ext) + len(body), 1, command,
                       0, 7, sub, pos, 0, correlation, len(ext)) + ext + body


publish = frame(10, 0, 0, offset,
                struct.pack(">BBBBHHQQ4s2s", 1, 0, 2, 1, 4, 2, 0, 1, b"ACME", b"p1"), quote)
delivery = frame(20, 19, offset, 1, struct.pack(">BBHQQ4s", 1, 2, 4, offset, 3, b"ACME"), quote)
vectors = {"publish.bin": publish, "delivery.bin": delivery}
for size in range(40, 44):
    vectors[f"invalid-{size}.bin"] = struct.pack(">I", size) + publish[4:size]
vectors["invalid-overrun.bin"] = publish[:46] + b"\xff\xff" + publish[48:]
vectors["invalid-flags.bin"] = publish[:7] + b"\x01" + publish[8:]
vectors["invalid-required.bin"] = publish[:44] + b"\x80\x52" + publish[46:]
if (root / "quote.sbe").read_bytes() != quote:
    sys.exit("quote.sbe does not match the independent Python encoding")
for name, content in vectors.items():
    path = root / "vectors" / name
    if sys.argv[1:] == ["--write"]:
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
    elif path.read_bytes() != content:
        sys.exit(f"{path} differs from independent encoding")
