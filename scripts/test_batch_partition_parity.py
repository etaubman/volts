#!/usr/bin/env python3
"""PR and full differential parity between TypeScript and Python reducers."""

import unittest

from batch_diff import run_parity


class BatchPartitionParityTests(unittest.TestCase):
    def test_quick_subset_matches_expected(self):
        report = run_parity("quick")
        self.assertEqual(report["disagreements"], 0, report)
        self.assertEqual(report["failed"], 0, report)

    def test_full_seeded_differential(self):
        report = run_parity("full")
        self.assertEqual(report["total"], 1010, report)
        self.assertEqual(report["disagreements"], 0, report)
        self.assertEqual(report["failed"], 0, report)


if __name__ == "__main__":
    unittest.main()