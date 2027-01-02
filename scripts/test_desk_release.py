"""Deterministic Q03-11 reporter controls. No host result is implied."""

from types import SimpleNamespace
import unittest

from desk_release import Audit, SECOND, TICK, VISIBLE, score, ticks


def fixture():
    users = []
    for i in range(2):
        audit = Audit(i)
        audit.address = ("127.0.0.1", 4000 + i)
        audit.fill(dict(desk=i, seq=1, symbol=0, state="WORKING"))
        audit.images.append((0, 20, (0,) * VISIBLE))
        users.append(audit.finish(SimpleNamespace(seen=1)))
    return SimpleNamespace(
        start=0, args=SimpleNamespace(users=2, drivers=1, market=40, protected=40,
                                      seconds=1, max_mib=3072),
        sent=dict(fills=SECOND, quotes=SECOND),
        completed=dict(fills=SECOND, quotes=SECOND),
        receiver_stats=[dict(users=users, drained=31 * SECOND)],
        peak_rss=1024, quote_times=list(range(40)),
        stats=dict(initialized=2, fillsAck=40, quotesAck=40, fillsSent=40, quotesSent=40),
    )


class Release(unittest.TestCase):
    def test_complete(self):
        self.assertTrue(all(score(fixture())["gates"].values()))

    def test_deadline_includes_publishers(self):
        for where in ("fills", "quotes", "reader"):
            load = fixture()
            if where == "reader":
                load.receiver_stats[0]["drained"] += 1
            else:
                load.completed[where] = 31 * SECOND + 1
            self.assertFalse(score(load)["gates"]["drained"])

    def test_independent_rates_and_counts(self):
        load = fixture()
        load.sent["quotes"] = 100 * SECOND // 95 + 1
        load.stats["fillsAck"] -= 1
        gates = score(load)["gates"]
        self.assertTrue(gates["fillsRate"] and gates["quotesReceipts"])
        self.assertFalse(gates["quotesRate"] or gates["fillsReceipts"])

    def test_multiplexed(self):
        load = fixture()
        a, b = load.receiver_stats[0]["users"]
        b["address"] = a["address"]
        self.assertFalse(score(load)["gates"]["sessions"])

    def test_same_count_wrong_digest(self):
        load = fixture()
        a, b = load.receiver_stats[0]["users"]
        b["digest"] = a["digest"]
        self.assertFalse(score(load)["gates"]["fanout"])

    def test_repair_cannot_change_past_ticks(self):
        old = (0,) * VISIBLE
        images = [(0, 20, old), (TICK + 1, None), (3 * TICK, 20, old)]
        self.assertEqual(list(ticks(images, [], 0, 0, 1)), [0, None, 0, 0])

    def test_visible_quote_lag(self):
        # Book zero's 21st event is symbol 20. Its first 20 are off screen.
        times = [1] * 800 + [3 * TICK]
        images = [(0, 20, (0,) * VISIBLE)]
        self.assertEqual(list(ticks(images, times, 0, 0, 1)), [0, 0, 3*TICK, 3*TICK])


if __name__ == "__main__":
    unittest.main()
