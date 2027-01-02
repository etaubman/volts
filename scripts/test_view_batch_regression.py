#!/usr/bin/env python3
"""Minimized view-batch reducer regression fixtures (Q05 failure classes)."""

import json
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import desk_p10_view_batch as batch

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "testing/fixtures/view-batch/manifest.json"


def load_regression_fixtures() -> list[dict]:
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    out = []
    for entry in manifest["fixtures"]:
        path = ROOT / entry["path"]
        out.append(json.loads(path.read_text(encoding="utf-8")))
    return out


class ViewBatchRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = load_regression_fixtures()

    def test_manifest_lists_six_failure_classes(self):
        self.assertEqual(len(self.cases), 6)

    def test_regression_fixtures(self):
        for case in self.cases:
            with self.subTest(case["id"]):
                reducer = batch.ViewBatchReducer(case["base"], True)
                for index, frame in enumerate(case["frames"]):
                    outcome = reducer.apply(frame)
                    step = case["expected"]["steps"][index]
                    self.assertEqual(outcome, step["outcome"], case["id"])
                    self.assertEqual(reducer.checkpoint, step["checkpoint"], case["id"])
                    self.assertEqual(reducer.visible_keys(), step["keys"], case["id"])
                    if outcome == "invalidate":
                        break
                result = batch.replay_case(case["base"], case["frames"], True)
                self.assertEqual(result["outcome"], case["expected"]["outcome"], case["id"])
                self.assertEqual(result["keys"], case["expected"]["keys"], case["id"])
                self.assertEqual(result["checkpoint"], case["expected"]["checkpoint"], case["id"])


if __name__ == "__main__":
    unittest.main()