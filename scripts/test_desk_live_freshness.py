"""Q03 PR controls. The final control opens real authenticated broker sessions."""
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import os
from pathlib import Path
import unittest

from desk_live_freshness import freshness, reconcile, scheduled_samples, topology
from dx_desk_load import ROOT, VoltsTestBroker, connect, frame, principal, send

BINARY = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve() / "debug" / "volts-broker"


class Freshness(unittest.TestCase):
    def test_q03_01_frozen_reader(self):
        events = list(range(0, 3001, 100))
        ticks = list(range(250, 3001, 250))
        frozen = list(scheduled_samples(3000, events, [(0, 0, 0)], ticks))
        live = list(scheduled_samples(3000, events, [(t, i, t) for i, t in enumerate(events)], ticks))
        self.assertEqual([s["lag"] for s in frozen], [200, 500, 700, 1000, 1200, 1500,
                                                     1700, 2000, 2200, 2500, 2700, 3000])
        readers = {user: live for user in range(500)}
        readers[17] = frozen
        self.assertEqual(freshness(readers), {"pooled": 0, "stale": {17}})

    def test_q03_02_unchanged_price(self):
        ticks = list(range(250, 10001, 250))
        still = list(scheduled_samples(10000, [0], [(0, 0, 0)], ticks))
        moving = list(scheduled_samples(10000, [0, *ticks], [(0, 0, 0)], ticks))
        self.assertEqual([s["versions"] for s in still], [0] * 40)
        self.assertEqual(freshness({"still": still, "moving": moving})["stale"], {"moving"})

    def test_q03_03_driver_stall(self):
        trace = list(scheduled_samples(1750, [0, 100, 300],
                                       [(0, 0, 0), (250, 1, 107), (1750, 2, 307)],
                                       [250, 1750]))
        self.assertEqual([s["drift"] for s in trace], [0, 1250, 1000, 750, 500, 250, 0])
        self.assertEqual(sum(s["missed"] for s in trace), 5)
        self.assertEqual([s["network"] for s in trace], [7] * 7)
        self.assertEqual([s["versions"] for s in trace], [0, 1, 1, 1, 1, 1, 0])

    def test_q03_04_same_count_gap(self):
        fills = [(i, {"qty": i * 2}) for i in range(1, 5)]
        actual = [fills[0], fills[2], fills[2], fills[3]]
        self.assertEqual(len(actual), len(fills))
        result = reconcile({"a": fills, "b": fills}, {"a": actual, "b": fills})
        self.assertEqual(result["a"], dict(sequence=False, digest=False))
        self.assertEqual(result["b"], dict(sequence=True, digest=True))
        changed = [(1, {"qty": 9}), *fills[1:]]
        self.assertEqual(reconcile({"a": fills}, {"a": changed})["a"],
                         dict(sequence=True, digest=False))

    def test_q03_05_multiplexed_views(self):
        users = [principal(f"user{i}", ["orders"]) for i in range(50)]
        with VoltsTestBroker(BINARY, principals=users) as broker:
            report = asyncio.run(self.open_views(broker.endpoint, users))
        self.assertEqual(report, dict(views=500, sockets=50, users=50, independent=False))

    async def open_views(self, url, users):
        async with AsyncExitStack() as stack, asyncio.timeout(30):
            counts = Counter()
            views = []
            for user in users:
                ws = await stack.enter_async_context(connect(url, user["tokens"][0], counts))
                for i in range(10):
                    sid = f'{user["id"]}-{i}'
                    # Count independent subscription IDs on each socket. The
                    # bounded query API has a separate per-session plan limit.
                    await send(ws, dict(op="SUBSCRIBE", topic="orders", rid=sid, sid=sid))
                    while True:
                        msg = await frame(ws, counts)
                        self.assertNotEqual(msg["op"], "ERROR", msg)
                        if msg["op"] == "SNAPSHOT_END":
                            self.assertEqual(msg["sid"], sid)
                            views.append((user["id"], ws.local_address, sid))
                            break
            return topology(views, 500)


if __name__ == "__main__":
    unittest.main()
