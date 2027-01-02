"""Owned loopback test broker. No attach mode or remote fault endpoint."""

from __future__ import annotations

from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
import time
from typing import Any
from uuid import uuid4

from .session import VoltsDisconnectError, VoltsSession


def _ports() -> tuple[int, int]:
    with ExitStack() as stack:
        ports = []
        for _ in range(2):
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            ports.append(listener.getsockname()[1])
        return ports[0], ports[1]


class _DropAck(VoltsSession):
    """Fail before a matching ACK reaches the application's pending request."""

    def __init__(self, owner: VoltsTestBroker, rid: str, strict_receipt: bool):
        super().__init__(owner.endpoint, dx=True, strict_receipt=strict_receipt,
                         client=owner.run_id, timeout=owner.timeout)
        self._owner = owner
        self._match = rid

    def _dispatch(self, msg):
        if msg.get("op") == "ACK" and msg.get("rid") == self._match and msg.get("level") == "APPLIED":
            self._owner.faults.append({"event": "drop-ack", "run": self._owner.run_id,
                                       "rid": self._match, "offset": msg["offset"],
                                       "achieved": msg["achieved"]})
            raise VoltsDisconnectError("Injected acknowledgement loss")
        super()._dispatch(msg)


class VoltsTestBroker:
    """Start the indicated binary in a fresh directory for this test only.

    Lifecycle methods block until the owned child reaches their postcondition.
    Use asyncio.to_thread for restart while other tasks are active.
    """

    def __init__(self, binary: str | Path, *, journaled: bool = False, timeout: float = 12,
                 query_indexes: list[dict[str, Any]] | None = None, exact_history: bool = False,
                 transactions: bool = False, work_queues: list[dict[str, Any]] | None = None,
                 principals: list[dict[str, Any]] | None = None):
        self.binary = Path(binary).resolve(strict=True)
        if not self.binary.is_file() or not 0 < timeout <= 60:
            raise ValueError("Expected a local binary and a timeout in (0, 60]")
        self._indexes = json.dumps(query_indexes,sort_keys=True,allow_nan=False) if query_indexes else None
        self.journaled = journaled
        self.exact_history = exact_history
        if transactions and not journaled:
            raise ValueError('Transactions need an owned journal')
        self.transactions = transactions
        if work_queues and (not journaled or not principals):
            raise ValueError("Named queue tests require owned storage and private principals")
        self._queues = json.dumps(work_queues, allow_nan=False) if work_queues else None
        self._acl = json.dumps({"principals":principals},allow_nan=False) if principals else None
        self.timeout = timeout
        self.run_id = uuid4().hex
        self._child: subprocess.Popen | None = None
        self._temporary: TemporaryDirectory | None = None
        self._endpoint = ""
        self.faults: list[dict[str, Any]] = []

    @property
    def endpoint(self) -> str:
        if not self._child or self._child.poll() is not None:
            raise RuntimeError("Local test broker is offline")
        return self._endpoint

    @property
    def directory(self) -> Path:
        if not self._temporary:
            raise RuntimeError("Test directory is closed")
        return Path(self._temporary.name)

    def __enter__(self):
        if self._temporary:
            raise RuntimeError("Test broker already started")
        self._temporary = TemporaryDirectory(prefix="volts-" + self.run_id + "-")
        try:
            self._start()
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *args):
        self.close()

    def _start(self):
        deadline = time.monotonic() + self.timeout
        # A caller's operator, cluster and auth settings must never reach this process.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VOLTS_")}
        # Readiness depends on the private child reporting both completed binds.
        env["RUST_LOG"] = "volts_broker::server=info"
        log = self.directory / "broker.log"
        tail = "startup timeout"
        while time.monotonic() < deadline:
            port, admin = _ports()
            args = [str(self.binary), "--ws-bind", f"127.0.0.1:{port}",
                    "--admin-bind", f"127.0.0.1:{admin}"]
            if self._queues:
                declarations = self.directory / "queues.json"
                declarations.write_text(self._queues, encoding="utf-8")
                args.extend(["--work-queues", str(declarations)])
            if self._acl:
                access = self.directory / "principals.json"
                with access.open("w",encoding="utf-8") as f:
                    access.chmod(0o600)
                    f.write(self._acl)
                args.extend(["--auth-file", str(access)])
            if self.transactions:
                args.append('--transactions')
            if self.exact_history:
                args.append("--exact-history")
            if self._indexes:
                catalog = self.directory / "indexes.json"
                catalog.write_text(self._indexes, encoding="utf-8")
                args.extend(["--query-indexes",str(catalog)])
            if self.journaled:
                args.extend(["--data-dir", str(self.directory / "data")])
            # Reachability alone can belong to an unrelated listener that
            # won the bind race. Only this process writes its startup log.
            # Exclude previous attempts and restarts in the same directory.
            with log.open("ab") as sink:
                start = sink.tell()
                self._child = subprocess.Popen(args, cwd=self.directory, env=env,
                    stdin=subprocess.DEVNULL, stdout=sink, stderr=subprocess.STDOUT,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            self._endpoint = f"ws://127.0.0.1:{port}/v1/ws"
            markers = (f"admin listening on 127.0.0.1:{admin}".encode(),
                       f"websocket listening on ws://127.0.0.1:{port}".encode())
            with log.open("rb") as source:
                while time.monotonic() < deadline and self._child.poll() is None:
                    source.seek(start)
                    lines = source.read().splitlines()
                    if all(any(line.endswith(marker) for line in lines) for marker in markers):
                        if self._child.poll() is None:
                            return
                    time.sleep(0.02)
                source.seek(start)
                tail = source.read()[-2048:].decode(errors="replace")
            if "address already in use" not in tail.lower() and "10048" not in tail:
                break
        self._stop()
        raise RuntimeError(f"Broker startup failed for {self.run_id}: {tail}")

    def _stop(self, *, crash: bool = False):
        child = self._child
        if not child:
            return
        if child.poll() is None:
            if crash:
                child.kill()
            else:
                child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        self._child = None

    def copy_storage(self, target: str | Path) -> Path:
        """Stop the owned journaled child, copy the image and reopen the source."""
        if not self.journaled or not self._child or self._child.poll() is not None:
            raise RuntimeError("Expected an active durable broker")
        self._stop()
        try:
            return shutil.copytree(self.directory / "data", target)
        finally:
            self._start()

    def restart(self, *, crash: bool = False):
        child = self._child
        if not child or child.poll() is not None:
            raise RuntimeError("No running broker owned by this handle")
        pid = child.pid
        self._stop(crash=crash)
        self.faults.append({"event": "kill" if crash else "stop", "pid": pid,
                            "exit": child.returncode, "run": self.run_id})
        self._start()

    def close(self):
        self._stop()
        if self._temporary:
            self._temporary.cleanup()
            self._temporary = None

    def client(self, *, strict_receipt: bool = False) -> VoltsSession:
        return VoltsSession(self.endpoint, dx=True, strict_receipt=strict_receipt,
                            client=self.run_id, timeout=self.timeout)

    def drop_ack(self, rid: str, *, strict_receipt: bool = False) -> VoltsSession:
        """Suppress one observed APPLIED receipt at the client dispatch boundary."""
        if not isinstance(rid, str) or not rid:
            raise ValueError("Match a specific publication request")
        return _DropAck(self, rid, strict_receipt)

    async def seed(self, rows: dict[str, dict[str, Any]], *, topic: str = "events",
                   floor: str = "APPLIED") -> str:
        levels = ["APPLIED", "WRITTEN", "DURABLE"]
        required = levels.index(floor)
        async with self.client(strict_receipt=floor == "DURABLE") as connection:
            for key, document in rows.items():
                ack = await connection.publish(key, document, topic=topic)
                if ack.get("level") != "APPLIED" or levels.index(ack.get("achieved","APPLIED")) < required:
                    raise AssertionError(f"Receipt floor missed for {key}")
        return await self.assert_state(rows, topic=topic)

    async def assert_state(self, expected: dict[str, dict[str, Any]], *, topic: str = "events") -> str:
        actual = {}
        async with self.client() as connection:
            handle = connection.topic(topic)
            count = await handle.count()
            if count.value != len(expected):
                raise AssertionError(f"{count.value} keys, expected {len(expected)}")
            keys = sorted(expected)
            for start in range(0, len(keys), 256):
                result = await handle.get_many(keys[start:start+256])
                if result.cut != count.cut:
                    raise AssertionError("Topic changed during verification")
                for row in result.value:
                    if row is None:
                        raise AssertionError("Missing seed key")
                    actual[row.key] = row.data
        def canonical(value):
            return json.dumps(value, sort_keys=True, ensure_ascii=False,
                              allow_nan=False, separators=(",", ":")).encode()
        if canonical(actual) != canonical(expected):
            raise AssertionError("State digest differs from seed")
        return hashlib.sha256(canonical(actual)).hexdigest()

    async def wait_for_cut(self, cut):
        async with self.client() as connection:
            result = await connection.topic(cut.topic).get("__test_probe__", min_position=cut,
                                                         deadline_ms=int(min(self.timeout, 10)*1000))
            if result.cut.generation != cut.generation or result.cut.offset < cut.offset:
                raise AssertionError("Broker returned an earlier or unrelated cut")
            return result.cut
