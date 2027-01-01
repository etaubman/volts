#!/usr/bin/env python3
"""Capture Connect F00 baseline transcripts against a local broker."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import websockets


ROOT = Path(__file__).resolve().parents[2]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_ready(admin: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{admin}/readyz", timeout=1) as response:
                if response.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001 - probe until the listener answers
            last = exc
        time.sleep(0.1)
    raise RuntimeError(f"broker not ready at {admin}: {last}")


class Broker:
    def __init__(self, binary: Path, data_dir: Path | None, extra_env: dict[str, str] | None = None):
        self.ws_port = free_port()
        self.admin_port = free_port()
        self.ws = f"ws://127.0.0.1:{self.ws_port}/v1/ws"
        self.admin = f"http://127.0.0.1:{self.admin_port}"
        env = os.environ.copy()
        if extra_env:
            env.update(extra_env)
        command = [
            str(binary),
            "--ws-bind",
            f"127.0.0.1:{self.ws_port}",
            "--admin-bind",
            f"127.0.0.1:{self.admin_port}",
        ]
        if data_dir is not None:
            command.extend(["--data-dir", str(data_dir)])
        self.proc = subprocess.Popen(
            command,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            wait_ready(self.admin)
        except Exception:
            self.close()
            output = self.proc.stdout.read() if self.proc.stdout else ""
            raise RuntimeError(f"broker failed to start:\n{output}") from None

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


async def recv_until(ws, predicate, timeout: float = 5.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        remaining = max(0.1, deadline - time.time())
        raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        frame = json.loads(raw)
        if frame.get("op") == "HEARTBEAT":
            continue
        if predicate(frame):
            return frame
    raise TimeoutError("expected frame did not arrive")


async def handshake(url: str, capabilities: list[str] | None) -> tuple[object, dict, dict]:
    ws = await websockets.connect(url, subprotocols=["flux.json.v1"])
    hello = {"op": "HELLO", "rid": "hello", "versions": [1], "client": "connect-f00"}
    if capabilities is not None:
        hello["capabilities"] = capabilities
    await ws.send(json.dumps(hello, separators=(",", ":")))
    welcome = await recv_until(ws, lambda frame: frame.get("op") in {"WELCOME", "ERROR"})
    return ws, hello, welcome


async def capture_profile(url: str, capabilities: list[str] | None) -> dict:
    ws, hello, welcome = await handshake(url, capabilities)
    await ws.close()
    return {"hello": hello, "welcome": welcome}


async def order_retry_bookmark(url: str, *, durable: bool) -> dict:
    caps = ["strict_receipt", "dx_extensions_v1"] if durable else ["snapshot", "progress"]
    ws, hello, welcome = await handshake(url, caps)
    if welcome.get("op") != "WELCOME":
        await ws.close()
        raise RuntimeError(f"handshake failed: {welcome}")
    if durable:
        floor = ((welcome.get("extensions") or {}).get("strict_receipt") or {}).get("floor")
        if floor != "DURABLE":
            await ws.close()
            raise RuntimeError(f"strict floor missing: {welcome}")

    publish = {
        "op": "PUBLISH",
        "rid": "ord-1",
        "topic": "connect.f00",
        "key": "order-1",
        "data": {"orderId": "order-1", "status": "WORKING", "qty": 10},
        "producerId": "connect-f00",
        "producerSeq": "1",
    }
    if durable:
        publish["receipt"] = "DURABLE"
    await ws.send(json.dumps(publish, separators=(",", ":")))
    first = await recv_until(ws, lambda frame: frame.get("rid") == "ord-1")

    retry = dict(publish)
    retry["rid"] = "ord-1-retry"
    await ws.send(json.dumps(retry, separators=(",", ":")))
    second = await recv_until(ws, lambda frame: frame.get("rid") == "ord-1-retry")

    conflict = dict(publish)
    conflict["rid"] = "ord-1-conflict"
    conflict["data"] = {"orderId": "order-1", "status": "WORKING", "qty": 11}
    await ws.send(json.dumps(conflict, separators=(",", ":")))
    third = await recv_until(ws, lambda frame: frame.get("rid") == "ord-1-conflict")

    subscribe = {
        "op": "SUBSCRIBE",
        "rid": "sub-1",
        "sid": "f00-book",
        "topic": "connect.f00",
        "mode": "snapshot_live",
        "bookmark": "EPOCH",
    }
    await ws.send(json.dumps(subscribe, separators=(",", ":")))
    frames = []
    while True:
        frame = await recv_until(ws, lambda item: item.get("sid") == "f00-book" or item.get("rid") == "sub-1")
        frames.append(frame)
        if frame.get("op") in {"SNAPSHOT_END", "REPLAY_END", "ERROR"}:
            break

    bookmark = {
        "op": "BOOKMARK_ACK",
        "rid": "bm-1",
        "topic": "connect.f00",
        "name": "connect-f00",
        "bookmark": first.get("offset", "1"),
    }
    await ws.send(json.dumps(bookmark, separators=(",", ":")))
    bookmark_ack = await recv_until(ws, lambda frame: frame.get("rid") == "bm-1")
    await ws.close()

    resume, _, resume_welcome = await handshake(url, caps)
    restore = {
        "op": "SUBSCRIBE",
        "rid": "sub-2",
        "sid": "f00-restore",
        "topic": "connect.f00",
        "bookmark": "MOST_RECENT",
        "bookmarkName": "connect-f00",
    }
    await resume.send(json.dumps(restore, separators=(",", ":")))
    restore_frames = []
    while True:
        frame = await recv_until(
            resume, lambda item: item.get("sid") == "f00-restore" or item.get("rid") == "sub-2"
        )
        restore_frames.append(frame)
        if frame.get("op") in {"REPLAY_END", "SNAPSHOT_END", "ERROR"}:
            break
    await resume.close()

    return {
        "hello": hello,
        "welcome": welcome,
        "publish": first,
        "retry": second,
        "conflict": third,
        "snapshot": frames,
        "bookmark_ack": bookmark_ack,
        "resume_welcome": resume_welcome,
        "resume": restore_frames,
    }


def capability_flags(welcome: dict) -> dict[str, bool]:
    extensions = welcome.get("extensions") if isinstance(welcome.get("extensions"), dict) else {}
    strict = extensions.get("strict_receipt") if isinstance(extensions, dict) else None
    return {
        "legacy_json": welcome.get("op") == "WELCOME" and welcome.get("version") == 1,
        "strict_receipt": isinstance(strict, dict)
        and strict.get("version") == 1
        and strict.get("floor") == "DURABLE",
        "dx_extensions_v1": isinstance(extensions, dict) and bool(extensions),
    }


async def capture_all(binary: Path) -> dict:
    transcripts: dict[str, dict] = {}
    capabilities: dict[str, dict] = {}
    round_trips: dict[str, dict] = {}

    memory = Broker(binary, None)
    try:
        transcripts["memory_legacy"] = await capture_profile(memory.ws, None)
        transcripts["memory_legacy_caps"] = await capture_profile(
            memory.ws, ["snapshot", "progress"]
        )
        transcripts["memory_strict_echo"] = await capture_profile(memory.ws, ["strict_receipt"])
        transcripts["memory_strict"] = await capture_profile(
            memory.ws, ["strict_receipt", "dx_extensions_v1"]
        )
        round_trips["memory"] = await order_retry_bookmark(memory.ws, durable=False)
    finally:
        memory.close()

    with tempfile.TemporaryDirectory(prefix="connect-f00-journal-") as journal:
        journaled = Broker(
            binary,
            Path(journal),
            extra_env={"VOLTS_WAL_SYNC_MODE": "inline"},
        )
        try:
            transcripts["journal_legacy"] = await capture_profile(journaled.ws, None)
            transcripts["journal_strict"] = await capture_profile(
                journaled.ws, ["strict_receipt", "dx_extensions_v1"]
            )
            round_trips["journal_strict"] = await order_retry_bookmark(
                journaled.ws, durable=True
            )
        finally:
            journaled.close()

    for name, transcript in transcripts.items():
        flags = capability_flags(transcript["welcome"])
        capabilities[name] = {
            "legacy_json": flags["legacy_json"],
            "strict_receipt": flags["strict_receipt"],
        }

    return {
        "transcripts": transcripts,
        "capabilities": capabilities,
        "round_trips": round_trips,
    }


def git_commit() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    parser.add_argument("--stress-client", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    captured = asyncio.run(capture_all(args.broker))
    report = {
        "phase": "F00",
        "broker_commit": git_commit(),
        "broker_sha256": sha256_file(args.broker),
        "stress_client_sha256": sha256_file(args.stress_client),
        "broker_path": str(args.broker),
        "stress_client_path": str(args.stress_client),
        **captured,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
