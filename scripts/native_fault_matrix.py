#!/usr/bin/env python3
"""Run native write, checkpoint and receipt faults on new and populated histories.

Run after building the native broker and layout inspector. Requires the same
Python client as native_recovery.py. Every trial uses its own private data copy.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from native_recovery import (
    LAYOUT, MANIFEST, OPEN, PROTO, PRODUCER_BASE, ROOT, broker, check, frontier,
    inventory, peer, publish, replay,
)

PHASES = (
    "before_append", "after_native_write", "after_append", "before_sync",
    "after_sync", "before_native_ledger", "after_native_ledger", "before_checkpoint",
    "before_checkpoint_rename", "after_checkpoint_rename", "before_segment_rotate",
    "after_segment_rotate", "before_publish", "after_publish", "after_checkpoint",
    "before_native_ack",
)


@dataclass(frozen=True)
class Profile:
    codec: str
    layout: Path
    fingerprint: str
    quote: bytes


def prepare(binary, out, profile):
    empty, single, history = [out / name for name in ["empty", "single", "history"]]
    with (out / "seed-acks.jsonl").open("x") as ledger:
        with broker(binary, out, "empty", empty, create=True, layout=profile.layout):
            check(frontier(empty) == (0, 0, 0), frontier(empty))
        with broker(binary, out, "single", single, create=True, layout=profile.layout) as (url, _, _):
            with peer(url, profile.fingerprint, profile.codec) as writer:
                publish(writer, 1, profile.quote, ledger)
        shutil.copytree(single, history)
        with broker(binary, out, "history", history, layout=profile.layout) as (url, _, _):
            with peer(url, profile.fingerprint, profile.codec) as writer:
                for seq in range(2, 141):
                    publish(writer, seq, profile.quote, ledger, floor=2 if seq % 70 == 0 else 1)
        check(frontier(history) == (140, 140, 70), frontier(history))
    # A valid conditional tombstone needs at least one committed image.
    return [("insert", empty, 0, profile.quote), ("delete", single, 1, b""),
            ("replace-history", history, 140, profile.quote), ("delete-history", history, 140, b"")]


def trial(binary, out, profile, phase, source, prior, body):
    data = shutil.copytree(source, out / "data")
    seq = prior + 1
    rejected = phase == "before_append"
    expected_sync = prior if phase in PHASES[:4] else seq
    with (out / "observer.jsonl").open("x") as ledger:
        def observe(**fields):
            print(json.dumps(fields, sort_keys=True), file=ledger, flush=True)

        observe(phase=phase, prior=prior, command="replace" if body else "delete",
                producer="p1", sequence=str(PRODUCER_BASE + seq), key="ACME",
                bodyHash=hashlib.sha256(body).hexdigest(), before=inventory(data))
        with broker(binary, out, "writer", data, fault=phase,
                    checkpoint_every=1, layout=profile.layout) as (url, child, _):
            with peer(url, profile.fingerprint, profile.codec) as writer:
                publish(writer, seq, body, ledger, expected=prior,
                        error="NO_SPACE" if rejected else "OUTCOME_UNKNOWN")
                child.kill()
        progress = frontier(data)
        observe(frontier=progress, crashed=inventory(data))
        check(progress[0] == expected_sync, (phase, progress))
        with broker(binary, out, "restart", data, layout=profile.layout) as (url, _, _):
            with peer(url, profile.fingerprint, profile.codec) as writer:
                publish(writer, seq, body, ledger, expected=prior, duplicate=not rejected)
                publish(writer, seq, body, ledger, expected=prior, duplicate=True)
            replay(url, profile.fingerprint, prior, seq, [(seq, 2 if body else 3)], profile.codec)
        check(frontier(data)[0] == seq, frontier(data))
        observe(recovered=seq, frontier=frontier(data), after=inventory(data))


def run(bins, out, primary):
    descriptor = json.loads(LAYOUT.read_text())
    descriptor["codecs"] = [primary, "sbe" if primary == "protobuf" else "protobuf"]
    layout = out / "layout.json"
    layout.write_text(json.dumps(descriptor))
    fingerprint = json.loads(subprocess.check_output(
        [bins / "volts-layout", MANIFEST, layout]))["fingerprint"]
    profile = Profile(primary, layout, fingerprint, PROTO if primary == "protobuf" else OPEN)
    with tempfile.TemporaryDirectory(dir=out) as temp, (out / "results.jsonl").open("x") as results:
        binary = shutil.copy2(bins / "volts-broker", Path(temp) / "volts-broker")
        digest = hashlib.sha256(binary.read_bytes()).hexdigest()
        cases = prepare(binary, out, profile)
        for name, source, prior, body in cases:
            for phase in PHASES:
                folder = out / f"{name}-{phase}"
                folder.mkdir()
                trial(binary, folder, profile, phase, source, prior, body)
                print(json.dumps({"case": name, "phase": phase, "offset": prior + 1,
                                  "broker": digest, "result": "PASS"}), file=results, flush=True)
    print(json.dumps({"result": "PASS", "trials": len(PHASES) * len(cases),
                      "broker": digest, "primary": primary, "evidence": str(out)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--primary", choices=["sbe", "protobuf"], default="sbe")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    run(args.bin_dir.resolve(), args.out.resolve(), args.primary)
