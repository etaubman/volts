#!/usr/bin/env python3
"""PR and full differential parity between TypeScript and Python reducers."""

import os
import unittest

from batch_diff import run_parity

FULL_ENV = "VOLTS_FULL_BATCH_PARITY"


class BatchPartitionParityTests(unittest.TestCase):
    def test_quick_subset_matches_expected(self):
        report = run_parity("quick")
        self.assertEqual(report["disagreements"], 0, report)
        self.assertEqual(report["failed"], 0, report)

    @unittest.skipUnless(os.environ.get(FULL_ENV), f"set {FULL_ENV}=1 for the seeded 1,010-case differential")
    def test_full_seeded_differential(self):
        report = run_parity("full")
        self.assertEqual(report["total"], 1010, report)
        self.assertEqual(report["disagreements"], 0, report)
        self.assertEqual(report["failed"], 0, report)


if __name__ == "__main__":
    unittest.main()