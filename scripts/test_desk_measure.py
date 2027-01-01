import unittest
from types import SimpleNamespace

from desk_measure import PERIOD, Reader, scheduled_ages, summarize


class DeskTrace(unittest.TestCase):
    def test_paint_delay_changes_only_scheduling_component(self):
        def sample(lag):
            reader = Reader(0)
            reader.paints = [[PERIOD + lag, 0, 2, [[1, 1, 3, 4, True, True]]]]
            run = SimpleNamespace(
                receiver_stats=[{"readers": [reader.record(False, False)]}],
                quote_acks=[2], start=0, end=3 * PERIOD, args=SimpleNamespace(measure="D1")
            )
            return summarize(run, 1, 1, 0, 1)

        normal, delayed = sample(0), sample(5 * PERIOD)
        for part in ("publishToReceipt", "commitToReceiptLower", "receiptToApply", "applyToTick"):
            self.assertEqual(normal[part], delayed[part])
        self.assertEqual(delayed["late"]["p99Ns"], 5 * PERIOD)
        self.assertEqual(normal["late"]["p99Ns"], 0)

    def test_frozen_reader(self):
        acks = [1 + i * 100_000_000 for i in range(30)]
        self.assertEqual(list(scheduled_ages(0, 12 * PERIOD, [], acks, 1, 0, 1)),
                         [i * PERIOD - 1 for i in range(1, 13)])

    def test_current_price_does_not_age(self):
        paints = [[1, 0, 3, []]]
        self.assertEqual(list(scheduled_ages(0, 40 * PERIOD, paints, [1, 2], 2, 0, 1)),
                         [0] * 40)

    def test_current_then_missing_in_visible_window(self):
        paints = [[PERIOD, 0, 5, []]]
        # Four seed rows, one event covered, first missing visible slot is 2.
        self.assertEqual(list(scheduled_ages(0, 2 * PERIOD, paints,
                                             [1, 2, PERIOD + 20], 4, 2, 1)),
                         [0, PERIOD - 20])

    def test_snapshot_after_repair_does_not_refresh_an_unchanged_version(self):
        r = Reader(0)
        rows = {"Q000": (1, 2)}
        r.pending["Q000"] = 3
        r.commit(rows, 2, 1, 4)
        r.paint(10, 0, 2, rows, rows, {})
        r.pending["Q000"] = 11
        r.commit(rows, 2, 1, 12)
        r.paint(20, 0, 2, rows, rows, {})
        self.assertEqual(r.paints[0][-1], [[1, 2, 3, 4, True, True]])
        self.assertEqual(r.paints[1][-1], [[1, 2, 11, 12, True, False]])

    def test_reject_wrong_version_at_cut(self):
        r = Reader(0)
        r.pending["Q000"] = 3
        with self.assertRaises(ValueError):
            r.commit({"Q000": (1, 2)}, 3, 1, 4)


if __name__ == "__main__":
    unittest.main()
