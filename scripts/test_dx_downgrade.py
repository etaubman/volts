"""Run one explicitly supplied pre-transaction binary against a disposable copy."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

import websockets

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients/python"))
from volts_client.testkit import VoltsTestBroker, _ports


async def commit(endpoint):
    async with websockets.connect(endpoint, open_timeout=5, close_timeout=2) as ws:
        async with asyncio.timeout(8):
            await ws.send(
                json.dumps(
                    {
                        "op": "HELLO",
                        "rid": "hello",
                        "versions": [1],
                        "client": "downgrade",
                        "capabilities": ["dx_extensions_v1", "dx_txn_v1"],
                    }
                )
            )
            hello = json.loads(await ws.recv())
            if hello["extensions"]["dx_txn_v1"]["version"] != 1:
                raise AssertionError("missing transaction negotiation")
            tx = {
                "op": "TRANSACT",
                "rid": "pair",
                "producerId": "migration",
                "producerSeq": "1",
                "txnId": "first",
                "topic": "orders",
                "receipt": "local-durable",
                "entries": [
                    {"kind": "put", "key": key, "data": {"qty": 17}}
                    for key in ("L", "R")
                ],
            }
            await ws.send(json.dumps(tx))
            reply = json.loads(await ws.recv())
            if reply.get("outcome") != "applied" or reply["cut"]["offset"] != "2":
                raise AssertionError(reply)
            return reply


def journals(folder):
    return {
        str(file.relative_to(folder)): hashlib.sha256(file.read_bytes()).hexdigest()
        for file in folder.rglob("*.log")
        if file.name.startswith("segment-")
    }


def check(candidate, previous):
    if candidate.samefile(previous):
        raise ValueError("Expected two distinct executables")
    with VoltsTestBroker(candidate, journaled=True, transactions=True) as owned:
        original = asyncio.run(commit(owned.endpoint))
        with tempfile.TemporaryDirectory(prefix="volts-legacy-") as temporary:
            target = owned.copy_storage(Path(temporary) / "copy")
            expected = journals(target)
            if not expected:
                raise AssertionError("No journal files in isolated copy")
            ws, admin = _ports()
            cmd = [
                str(previous),
                "--ws-bind",
                f"127.0.0.1:{ws}",
                "--admin-bind",
                f"127.0.0.1:{admin}",
                "--data-dir",
                str(target),
            ]
            child = subprocess.run(
                cmd,
                cwd=temporary,
                timeout=8,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
            )
            if (
                child.returncode != 1
                or "unsupported format version" not in child.stdout.lower()
            ):
                raise AssertionError(child.stdout[-1000:])
            if journals(target) != expected:
                raise AssertionError(
                    "Reader altered a WAL segment during version refusal"
                )
            print(
                "Previous broker refused transaction journal and preserved all segment digests"
            )
        retry = asyncio.run(commit(owned.endpoint))
        if (
            retry.get("duplicate") is not True
            or retry["entries"] != original["entries"]
        ):
            raise AssertionError(retry)
        print("Upgraded broker restored the original receipt")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--previous", type=Path, required=True)
    args = parser.parse_args()
    check(args.candidate.resolve(strict=True), args.previous.resolve(strict=True))
