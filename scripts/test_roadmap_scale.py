"""Tests for the subscriber scaling analysis."""
import math
import unittest

import roadmap_bench as bench
import roadmap_scale as scale


def samples(fn, rounds=3):
    return {n: [{"value": fn(n), "next": fn(n) <= 400, "stretch": fn(n) <= 150}
                for _ in range(rounds)] for n in scale.CORE}


class ScalingTests(unittest.TestCase):
    def test_default_scorecard_unchanged(self):
        self.assertEqual(bench.DEFAULT_CASES, ("r0", "v1", "j1", "v10", "j10", "p1", "p10", "replay"))
        for n in bench.SCALING_READERS:
            self.assertEqual(bench.TARGETS[f"p{n}"], (400, 150))

    def test_sublinear_curve_can_miss_original_ten_reader_stretch(self):
        result = scale.analyze(samples(lambda n: 100 * math.sqrt(n)), 30)
        self.assertAlmostEqual(result["logLogSlope"], .5)
        self.assertTrue(result["eligibleForReview"])
        self.assertFalse(result["everyTenReaderWithin150us"])

    def test_rejects_linear_and_late_knee(self):
        for fn in [lambda n: 30*n, lambda n: 120 if n <= 5 else 280]:
            result = scale.analyze(samples(fn), 30)
            self.assertFalse(result["medianGrowthBelowProportional"])
            self.assertFalse(result["eligibleForReview"])

    def test_fixed_cost_does_not_imply_diminishing_marginal_growth(self):
        result = scale.analyze(samples(lambda n: 90 + 10*n), 30)
        self.assertTrue(result["medianGrowthBelowProportional"])
        self.assertFalse(result["decliningMarginalCost"])
        self.assertFalse(result["eligibleForReview"])

    def test_bad_repeat_and_tail_breach_cannot_hide_in_medians(self):
        for n, field, value in [(10, "value", 330), (4, "next", False), (1, "stretch", False)]:
            points = samples(lambda r: 100 + 20 * math.sqrt(r))
            points[n][2][field] = value
            self.assertFalse(scale.analyze(points, 30)["eligibleForReview"])

    def test_rejects_incomplete_or_invalid_curves(self):
        for bad in [[], [{"error": "missing report"}]*3, [{"value": float("nan")}]*3]:
            points = samples(lambda n: 110)
            points[2] = bad
            with self.assertRaises(ValueError):
                scale.summarize(points)
        with self.assertRaises(ValueError):
            scale.summarize({})

    def test_screen_is_not_qualification(self):
        for rounds, seconds in [(2, 30), (3, 3)]:
            result = scale.analyze(samples(lambda n: 100 * math.sqrt(n), rounds), seconds)
            self.assertFalse(result["eligibleForReview"])


if __name__ == "__main__":
    unittest.main()
