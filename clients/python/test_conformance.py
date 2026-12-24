#!/usr/bin/env python3
"""Wire + live broker conformance for R6_SDK."""

from __future__ import annotations

import ctypes
import json
import os
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
LIB = REPO / "target" / "release" / "libvolts_ffi.so"
FIXTURE = REPO / "fixtures" / "binary" / "golden-welcome.bin"


def test_ffi_golden() -> None:
    if not LIB.exists():
        raise SystemExit(f"missing {LIB}; run cargo build -p volts-ffi --release")
    lib = ctypes.CDLL(str(LIB))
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
    payload = (ctypes.c_ubyte * 4096)()
    plen = lib.volts_decode_frame(buf, n, payload, 4096)
    assert plen > 0
    raw = bytes(payload[: plen]) + b"\0"
    assert lib.volts_validate_welcome_json(raw) == 0
    print("python_ffi_golden_ok")


def test_fixture_file() -> None:
    if FIXTURE.exists():
        data = FIXTURE.read_bytes()
        assert len(data) >= 40
        print(f"python_fixture_ok bytes={len(data)}")


def test_live_broker(url: str) -> None:
    sys.path.insert(0, str(Path(__file__).parent))
    from volts_client.session import run_live_smoke

    run_live_smoke(url)
    print("python_live_broker_ok")


def main() -> None:
    test_ffi_golden()
    test_fixture_file()
    url = os.environ.get("VOLTS_WS_URL")
    if url:
        test_live_broker(url)
    else:
        print("python_live_skipped (set VOLTS_WS_URL for live harness)")


if __name__ == "__main__":
    main()