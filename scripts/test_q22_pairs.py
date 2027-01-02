import unittest

from q22_pairs import compare


def pairs():
    return [dict(side=side, round=n, acked=100, delivered=0, value=1020000, next=True)
            for n in range(1, 6) for side in ("base", "candidate")]


class PairedWork(unittest.TestCase):
    def test_misses_stay_visible(self):
        rows = pairs()
        rows[1]["value"] = 920000
        report = compare("r0", rows)
        self.assertEqual(report["validPairs"], 5)
        self.assertEqual(report["stretchSuccess"], 4)
        self.assertEqual(report["trials"][1]["deltaFromMillion"], -80000)
        self.assertTrue(report["failures"])

    def test_unequal_pairs_have_no_ratio(self):
        for key in ("acked", "delivered"):
            rows = pairs()
            rows[1][key] += 1
            rows[1]["value"] = 0
            report = compare("r0", rows)
            self.assertEqual(report["validPairs"], 4)
            self.assertEqual(report["minRatio"], 1)
            self.assertEqual(report["trials"][1]["failure"], "unequal work")
            self.assertTrue(report["failures"])

    def test_failed_trial_prevents_pass(self):
        rows = pairs()
        rows[0] = dict(round=1, side="base", failure="driver exited", unverifiedRate=900000)
        report = compare("r0", rows)
        self.assertEqual(report["validPairs"], 4)
        self.assertEqual(len(report["trials"]), 10)
        self.assertEqual(report["trials"][0]["deltaFromMillion"], -100000)
        self.assertTrue(report["failures"])


if __name__ == "__main__":
    unittest.main()
