#!/usr/bin/env python3
"""P10 fixture consumer checks. Does not apply performance thresholds."""

import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import desk_p10_view_batch as batch


class DeskP10ViewBatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = batch.load_fixtures()

    def test_echo_is_not_positive_negotiation(self):
        self.assertFalse(batch.view_batch_negotiated({"capabilities": ["dx_view_batch_v1"]}))
        self.assertFalse(batch.view_batch_negotiated({"extensions": {}}))
        self.assertTrue(batch.view_batch_negotiated({"extensions": {"dx_view_batch_v1": {"version": 1}}}))

    def test_unnegotiated_batch_is_refused(self):
        case = self.fixtures["cases"][0]
        result = batch.replay_case(self.fixtures["base"], case["frames"], False)
        self.assertEqual(result["outcome"], "invalidate")
        self.assertEqual(result["keys"], ["A", "B"])
        self.assertEqual(result["checkpoint"], "100")

    def test_frozen_fixtures_match_expected_windows(self):
        for case in self.fixtures["cases"]:
            timeout = case["id"] == "incomplete-timeout"
            result = batch.replay_case(self.fixtures["base"], case["frames"], True, timeout)
            self.assertEqual(result["outcome"], case["expected"], case["id"])
            self.assertEqual(result["keys"], case["expectedVisibleKeys"], case["id"])
            if case["expected"] == "commit":
                self.assertEqual(result["checkpoint"], "103", case["id"])
            else:
                self.assertEqual(result["checkpoint"], "100", case["id"])

    def test_two_part_group_stays_private_until_the_last_part(self):
        case = next(item for item in self.fixtures["cases"] if item["id"] == "valid-two-parts")
        reducer = batch.ViewBatchReducer(self.fixtures["base"], True)
        self.assertEqual(reducer.apply(case["frames"][0]), "staged")
        self.assertEqual(reducer.visible_keys(), ["A", "B"])
        self.assertEqual(reducer.checkpoint, "100")
        self.assertEqual(reducer.apply(case["frames"][1]), "commit")
        self.assertEqual(reducer.visible_keys(), ["B", "C"])


if __name__ == "__main__":
    unittest.main()
