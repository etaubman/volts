"""Application CLI contract against owned loopback processes and a lost-ACK peer."""
import asyncio
from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import websockets

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve() / "debug"
CLI = BIN / ("volts.exe" if os.name == "nt" else "volts")


class ApplicationCli(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.directory = Path(scratch.name)
        self.env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VOLTS_")}
        self.env["PATH"] = str(BIN) + os.pathsep + self.env["PATH"]
        self.env["VOLTS_ADMIN_TOKEN"] = "unused-admin-canary"
        self.settings = []
        self.invoke("init", "demo")
        self.directory /= "demo"

    def invoke(self, *args, code=0):
        result = subprocess.run([CLI, *self.settings, *args], cwd=self.directory, env=self.env,
                                text=True, capture_output=True, timeout=15)
        for key in ("VOLTS_ADMIN_TOKEN", "VOLTS_TOKEN", "DESK_TOKEN"):
            if self.env.get(key):
                self.assertNotIn(self.env[key], result.stdout + result.stderr)
        self.assertEqual(result.returncode, code, (args, result.stderr))
        if code and code != 8:
            self.assertFalse(result.stdout)
        return [json.loads(line) for line in result.stdout.splitlines()]

    def invoke_raw(self, *args, cwd=None, code=0):
        result = subprocess.run([CLI, *args], cwd=cwd or self.directory, env=self.env,
                                text=True, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, code, (args, result.stderr))
        return result

    @contextmanager
    def dev(self):
        with subprocess.Popen([CLI, "dev", "--stop-on-input"], cwd=self.directory, env=self.env,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) as proc:
            try:
                ready = proc.stdout.readline()
                self.assertTrue(ready)
                info = json.loads(ready)
                token_file = Path(info["tokenFile"])
                self.env["VOLTS_TOKEN"] = token_file.read_text(encoding="utf-8")
                self.assertNotIn(self.env["VOLTS_TOKEN"], ready)
                self.assertNotIn(self.env["VOLTS_ADMIN_TOKEN"], ready)
                self.assertTrue(info["endpoint"].startswith("ws://127.0.0.1:"))
                self.assertGreater(info["pid"], 0)
                self.settings = ["--endpoint", info["endpoint"]]
                yield info
            finally:
                try:
                    output, errors = proc.communicate(input="\n", timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
                self.assertEqual((proc.returncode, output), (0, ""))
                self.assertTrue(
                    errors == ""
                    or errors.startswith("warning: development topic `orders` is deprecated"),
                    errors,
                )
        self.assertFalse(token_file.parent.exists())

    def test_scaffold_and_development_boundary(self):
        config = self.directory / "volts.yaml"
        original = config.read_bytes()
        self.invoke("init", ".", code=2)
        self.assertEqual(config.read_bytes(), original)
        self.invoke("dev", "--profile", "production", "--stop-on-input", code=2)
        config.write_text('{"environment":"production"}')
        self.invoke("dev", "--stop-on-input", code=2)
        config.write_bytes(original)
        self.invoke("publish", "events", "A", "--data", "{}", code=2)
        with self.dev() as info:
            conn = HTTPConnection("127.0.0.1", info["adminPort"], timeout=3)
            try:
                conn.request("POST", "/admin/v1/generation/bump",
                             headers={"Authorization": "Bearer " + self.env["VOLTS_TOKEN"]})
                self.assertEqual(conn.getresponse().status, 401)
            finally:
                conn.close()
            self.invoke("get", "restricted", "a", code=3)
            self.invoke("inspect", "--token-env", "VOLTS_ADMIN_TOKEN", code=3)
            self.assertTrue(self.invoke("doctor")[0]["ready"])

    def test_read_write_and_authorization(self):
        with self.dev() as info:
            self.assertFalse(self.invoke("get", "events", "absent")[0]["found"])
            run = subprocess.run([sys.executable, "client.py", info["endpoint"], info["tokenFile"]],
                                 check=True, cwd=self.directory, text=True, capture_output=True,
                                 env=self.env, timeout=30)
            self.assertNotIn(self.env["VOLTS_TOKEN"], run.stdout + run.stderr)
            receipt, result = map(json.loads, run.stdout.splitlines())
            self.assertEqual(receipt["achieved"], "DURABLE")
            self.assertEqual(result["key"], "A")
            self.invoke("get", "restricted", "A", code=3)
            self.invoke("publish", "restricted", "A", "--data", "{}", code=3)
            batch = self.directory / "batch.json"
            batch.write_text(json.dumps([{"key": "B", "data": {"value": 200}},
                                         {"key": "A", "data": {"value": 300}, "ifAbsent": True}]))
            replies = self.invoke("batch", "events", "--file", batch, code=8)
            self.assertEqual(len(replies), 1)
            self.assertEqual(self.invoke("get", "events", "A")[0]["row"]["data"]["value"], 100)
            self.assertTrue(self.invoke("get", "events", "B")[0]["found"])

    def test_profile_paging_and_streams(self):
        with self.dev() as info:
            self.env["DESK_TOKEN"] = self.env.pop("VOLTS_TOKEN")
            profile = self.directory / "profiles.json"
            profile.write_text(json.dumps({"profiles":{"desk":{"endpoint": info["endpoint"],
                                                               "tokenEnv":"DESK_TOKEN"}}}))
            profile.chmod(0o600)
            self.settings = ["--profile", "desk", "--profiles-file", profile]
            self.invoke("doctor", "--endpoint", info["endpoint"], code=2)
            self.invoke("topic", "list", code=4)
            for key in "ABC":
                self.invoke("publish", "events", key, "--data", "@record.json", "--guarantee", "journaled")
            desc = self.invoke("topic", "describe", "events")[0]
            query = ["events", "--where", "value >= :min", "--param", "min=100", "--select", "value"]
            self.invoke("explain", *query)
            result = self.invoke("query", *query, "--page-size", "1", "--format", "jsonl")
            self.assertEqual([item["row"]["key"] for item in result], list("ABC"))
            self.invoke("query", *query, "--page-size", "1", "--max-rows", "2", code=4)
            self.invoke("query", *query, "--param", "unused=1", code=2)
            self.assertEqual(self.invoke("watch", *query, "--snapshot-only")[-1]["op"], "SNAPSHOT_END")
            view = self.invoke("viewport", "events", "--limit", "1", "--move", "1", "--move", "2")
            self.assertEqual(view[-1]["revision"], 3)
            replay = ["replay", "events", "--after", "1", "--through", "3", "--generation"]
            self.assertEqual([f["key"] for f in self.invoke(*replay, desc["generation"])], ["B", "C"])
            self.invoke(*replay, "invalid", code=7)
            profile.write_text('{"profiles":{"desk":{"token":"secret"}}}')
            self.invoke("inspect", code=2)

    def test_lost_ack_and_deadline(self):
        async def run():
            async def peer(ws, *_):
                hello = json.loads(await ws.recv())
                await ws.send(json.dumps({"op":"WELCOME","rid":hello["rid"],"role":"primary"}))
                frame = json.loads(await ws.recv())
                if frame["op"] == "GET":
                    await ws.wait_closed()
                else:
                    self.assertEqual(frame["op"], "PUBLISH")
                    await ws.close()

            async with websockets.serve(peer, "127.0.0.1", 0) as server:
                self.settings = ["--endpoint", f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/ws"]
                await asyncio.to_thread(self.invoke, "publish", "events", "A", "--data", "{}", code=5)
                await asyncio.to_thread(self.invoke, "get", "events", "A", "--deadline-ms", "500", code=6)
        asyncio.run(run())

    def test_starter_is_default_and_trading_remains_an_alias(self):
        starter = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(starter, ignore_errors=True))
        created = self.invoke_raw("init", "fresh", cwd=starter)
        self.assertEqual(json.loads(created.stdout)["config"], "volts.yaml")
        config = json.loads((starter / "fresh" / "volts.yaml").read_text())
        self.assertEqual(config["topic"], "events")
        self.assertTrue((starter / "fresh" / "record.json").exists())
        self.assertTrue((starter / "fresh" / "events.schema.json").exists())
        self.assertNotIn("deprecated", created.stderr)

        trading = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(trading, ignore_errors=True))
        warned = self.invoke_raw("init", "legacy", "--template", "trading", cwd=trading)
        self.assertIn("deprecated", warned.stderr)
        self.assertIn("starter", warned.stderr)
        legacy = json.loads((trading / "legacy" / "volts.yaml").read_text())
        self.assertEqual(legacy["topic"], "orders")
        self.assertTrue((trading / "legacy" / "order.json").exists())
        self.assertIn("qty", (trading / "legacy" / "order.json").read_text())

        previous = self.directory
        self.directory = trading / "legacy"
        try:
            with self.dev() as info:
                run = subprocess.run(
                    [sys.executable, "client.py", info["endpoint"], info["tokenFile"]],
                    check=True, cwd=self.directory, text=True, capture_output=True,
                    env=self.env, timeout=30)
                receipt, result = map(json.loads, run.stdout.splitlines())
                self.assertEqual(receipt["achieved"], "DURABLE")
                self.assertEqual(result["key"], "A")
                self.assertEqual(self.invoke("get", "orders", "A")[0]["row"]["data"]["qty"], 100)
                self.assertEqual(self.invoke("get", "events", "A")[0]["row"]["data"]["qty"], 100)
        finally:
            self.directory = previous
            self.settings = []


if __name__ == "__main__":
    unittest.main()
