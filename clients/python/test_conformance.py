#!/usr/bin/env python3
"""Wire + live broker conformance for R6_SDK."""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
LIB = REPO / "target" / "release" / "libvolts_ffi.so"
FIXTURE = REPO / "fixtures" / "binary" / "golden-welcome.bin"


def test_ffi_golden(library: Path = LIB) -> None:
    if not library.exists():
        raise SystemExit(f"missing {library}; run cargo build -p volts-ffi --release")
    lib = ctypes.CDLL(str(library.resolve()))
    lib.volts_golden_welcome_frame.argtypes = [
        ctypes.POINTER(ctypes.c_ubyte),
        ctypes.c_size_t,
    ]
    lib.volts_golden_welcome_frame.restype = ctypes.c_ssize_t
    lib.volts_decode_frame.argtypes = [
        ctypes.POINTER(ctypes.c_ubyte),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_ubyte),
        ctypes.c_size_t,
    ]
    lib.volts_decode_frame.restype = ctypes.c_ssize_t
    lib.volts_validate_welcome_json.argtypes = [ctypes.c_char_p]
    lib.volts_validate_welcome_json.restype = ctypes.c_int

    buf = (ctypes.c_ubyte * 4096)()
    n = lib.volts_golden_welcome_frame(buf, 4096)
    assert n > 0
    assert bytes(buf[:n]) == FIXTURE.read_bytes()
    payload = (ctypes.c_ubyte * 4096)()
    plen = lib.volts_decode_frame(buf, n, payload, 4096)
    assert plen > 0
    raw = bytes(payload[:plen])
    assert json.loads(raw)["op"] == "WELCOME"
    assert lib.volts_validate_welcome_json(raw) == 0
    print("python_ffi_golden_ok")


def test_fixture_file() -> None:
    data = FIXTURE.read_bytes()
    assert len(data) >= 44
    assert int.from_bytes(data[:4], "big") == len(data)
    assert data[4:6] == bytes((1, 2))
    print(f"python_fixture_ok bytes={len(data)}")


def test_live_broker(url: str) -> None:
    sys.path.insert(0, str(Path(__file__).parent))
    from volts_client.session import run_live_smoke

    run_live_smoke(url)
    print("python_live_broker_ok")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wire-only", type=Path, metavar="LIBRARY",
                        help="check this native library and the fixture without a broker")
    args = parser.parse_args()
    test_fixture_file()
    test_ffi_golden(args.wire_only or LIB)
    if args.wire_only:
        return
    url = os.environ.get("VOLTS_WS_URL")
    if url:
        test_live_broker(url)
    else:
        print("python_live_skipped (set VOLTS_WS_URL for live harness)")


if __name__ == "__main__":
    main()
