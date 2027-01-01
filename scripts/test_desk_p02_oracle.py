#!/usr/bin/env python3
"""P02 oracle negative controls. Does not apply proposed performance thresholds."""

import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import desk_p02_oracle as oracle


class DeskP02OracleTests(unittest.TestCase):
    def test_valid_trace_passes_and_corruptions_fail(self):
        result = oracle.negative_duplicate_and_rank()
        self.assertTrue(result["validAccepted"])
        self.assertTrue(result["duplicateRejected"])
        self.assertTrue(result["rankRejected"])

    def test_frozen_screen_raises_all_sample_age(self):
        report = oracle.run_scenario("bounded-stall")
        self.assertGreater(report["allSampleMaxAgeMs"], 0)
        self.assertGreater(report["allSamples"], report["changedOnlySamples"])
        self.assertGreater(report["allSampleMaxAgeMs"], report["changedOnlyMaxAgeMs"])

    def test_persistent_overload_cannot_claim_full_delivery(self):
        report = oracle.run_scenario("persistent-overload")
        self.assertFalse(report["fullDeliveryClaim"])
        self.assertEqual(report["class"], "under-driven")
        healthy = oracle.run_scenario("steady")
        self.assertTrue(healthy["fullDeliveryClaim"])
        self.assertEqual(healthy["class"], "ok")

    def test_original_desk_script_is_unmodified_control(self):
        root = Path(__file__).resolve().parents[1]
        text = (root / "scripts/dx_desk_load.py").read_text(encoding="utf-8")
        self.assertIn("await asyncio.sleep(0.02)", text)
        self.assertNotIn("desk_p02_oracle", text)


if __name__ == "__main__":
    unittest.main()
