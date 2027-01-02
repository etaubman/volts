#!/usr/bin/env python3
"""Validate a Connect F00 baseline report.

Paired evidence is valid only when the recorded broker commit and stress-client
hash still match the files on disk. A capability that the transcript did not
observe cannot be marked enabled.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path


class VerifyError(Exception):
    """The report failed a named F00 check."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_report(path: Path) -> dict:
    try:
        report = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise VerifyError(f"cannot read report {path}: {exc}") from exc
    if not isinstance(report, dict):
        raise VerifyError("report must be a JSON object")
    return report


def require_hex(value: object, name: str, length: int) -> str:
    if not isinstance(value, str) or len(value) != length:
        raise VerifyError(f"{name} must be a {length}-character hex string")
    try:
        int(value, 16)
    except ValueError as exc:
        raise VerifyError(f"{name} is not hexadecimal") from exc
    return value.lower()


def observed_enabled(transcript: dict, name: str) -> bool:
    welcome = transcript.get("welcome")
    if not isinstance(welcome, dict):
        return False
    extensions = welcome.get("extensions")
    if name == "strict_receipt":
        if not isinstance(extensions, dict):
            return False
        strict = extensions.get("strict_receipt")
        return (
            isinstance(strict, dict)
            and strict.get("version") == 1
            and strict.get("floor") == "DURABLE"
        )
    if name == "legacy_json":
        return welcome.get("op") == "WELCOME" and welcome.get("version") == 1
    if isinstance(extensions, dict) and name in extensions:
        entry = extensions[name]
        return isinstance(entry, dict) and entry.get("version") == 1
    capabilities = welcome.get("capabilities")
    return isinstance(capabilities, list) and name in capabilities and name != "strict_receipt"


def verify_report(
    report: dict,
    *,
    broker_commit: str | None = None,
    stress_client: Path | None = None,
) -> None:
    commit = require_hex(report.get("broker_commit"), "broker_commit", 40)
    client_hash = require_hex(report.get("stress_client_sha256"), "stress_client_sha256", 64)
    if broker_commit is not None and broker_commit.lower() != commit:
        raise VerifyError(
            "broker commit changed; paired evidence is invalid "
            f"(report {commit}, current {broker_commit.lower()})"
        )
    if stress_client is not None:
        current = sha256_file(stress_client)
        if current != client_hash:
            raise VerifyError(
                "stress client hash changed; paired evidence is invalid "
                f"(report {client_hash}, current {current})"
            )

    capabilities = report.get("capabilities")
    transcripts = report.get("transcripts")
    if not isinstance(capabilities, dict) or not isinstance(transcripts, dict):
        raise VerifyError("report needs capabilities and transcripts objects")

    for profile, claimed in capabilities.items():
        if not isinstance(claimed, dict):
            raise VerifyError(f"capabilities.{profile} must be an object")
        transcript = transcripts.get(profile)
        if not isinstance(transcript, dict):
            raise VerifyError(f"missing transcript for profile {profile}")
        for name, enabled in claimed.items():
            if enabled is True and not observed_enabled(transcript, name):
                raise VerifyError(
                    f"capability {name} is marked enabled for {profile} "
                    "but the transcript does not show it"
                )
            if enabled not in (True, False):
                raise VerifyError(f"capability {name} for {profile} must be true or false")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--broker-commit")
    parser.add_argument("--stress-client", type=Path)
    args = parser.parse_args(argv)
    try:
        verify_report(
            load_report(args.report),
            broker_commit=args.broker_commit,
            stress_client=args.stress_client,
        )
    except VerifyError as exc:
        print(f"F00-C02 FAIL: {exc}", file=sys.stderr)
        return 1
    print("F00-C02 PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
