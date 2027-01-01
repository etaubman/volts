#!/usr/bin/env python3
"""Negative controls for the F00 evidence verifier."""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from f00_verify import VerifyError, verify_report


COMMIT = "a787056ace52fcea19805c1b659807a992573028"
OTHER = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"


def write_client(directory: Path, payload: bytes) -> tuple[Path, str]:
    path = directory / "volts_stress_bench"
    path.write_bytes(payload)
    return path, hashlib.sha256(payload).hexdigest()


def sample_report(client_hash: str) -> dict:
    return {
        "broker_commit": COMMIT,
        "stress_client_sha256": client_hash,
        "capabilities": {
            "memory_legacy": {"legacy_json": True, "strict_receipt": False},
            "memory_strict": {"legacy_json": True, "strict_receipt": True},
        },
        "transcripts": {
            "memory_legacy": {
                "welcome": {
                    "op": "WELCOME",
                    "version": 1,
                    "capabilities": ["snapshot", "progress"],
                }
            },
            "memory_strict": {
                "welcome": {
                    "op": "WELCOME",
                    "version": 1,
                    "capabilities": ["strict_receipt", "dx_extensions_v1"],
                    "extensions": {"strict_receipt": {"version": 1, "floor": "DURABLE"}},
                }
            },
        },
    }


class F00VerifyTests(unittest.TestCase):
    def test_matching_commit_and_hash_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client, digest = write_client(Path(tmp), b"stress-client")
            verify_report(
                sample_report(digest),
                broker_commit=COMMIT,
                stress_client=client,
            )

    def test_changed_broker_commit_invalidates_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client, digest = write_client(Path(tmp), b"stress-client")
            with self.assertRaises(VerifyError) as raised:
                verify_report(
                    sample_report(digest),
                    broker_commit=OTHER,
                    stress_client=client,
                )
            self.assertIn("broker commit changed", str(raised.exception))

    def test_changed_stress_client_hash_invalidates_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client, digest = write_client(Path(tmp), b"stress-client")
            client.write_bytes(b"other-client")
            with self.assertRaises(VerifyError) as raised:
                verify_report(
                    sample_report(digest),
                    broker_commit=COMMIT,
                    stress_client=client,
                )
            self.assertIn("stress client hash changed", str(raised.exception))

    def test_echoed_capability_cannot_appear_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, digest = write_client(Path(tmp), b"stress-client")
            report = sample_report(digest)
            report["capabilities"]["memory_legacy"]["strict_receipt"] = True
            with self.assertRaises(VerifyError) as raised:
                verify_report(report)
            self.assertIn("strict_receipt", str(raised.exception))
            self.assertIn("does not show it", str(raised.exception))

    def test_capability_echo_without_floor_is_not_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, digest = write_client(Path(tmp), b"stress-client")
            report = sample_report(digest)
            report["transcripts"]["memory_strict"]["welcome"] = {
                "op": "WELCOME",
                "version": 1,
                "capabilities": ["strict_receipt", "dx_extensions_v1"],
                "extensions": {},
            }
            with self.assertRaises(VerifyError):
                verify_report(report)


if __name__ == "__main__":
    unittest.main()
