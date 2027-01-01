import unittest
from flake_rates import aggregate, parse


class Rates(unittest.TestCase):
    def test_separate_targets_and_ignored(self):
        rows, errors = parse("""
     Running tests/a.rs (target/debug/deps/a-1234)
test same ... FAILED
test skip ... ignored, host only
test result: FAILED. 0 passed; 1 failed; 1 ignored; 0 measured; 0 filtered out
   Doc-tests foo
test same ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
""".splitlines())
        self.assertFalse(errors)
        summary = aggregate([rows, rows])
        self.assertEqual([r["rate"] for r in summary], [0, 1, None])
        self.assertEqual(summary[1]["failures"], [1, 2])

    def test_strict_boundary_and_missing_runs(self):
        rounds = [{"a": "FAILED", "b": "FAILED"}] + [{"a": "ok", "b": "ok"}] * 98
        a, b = aggregate(rounds + [{"a": "ok"}])
        self.assertFalse(a["flag"])
        self.assertTrue(b["flag"])
        self.assertEqual(b["runs"], 99)

    def test_incomplete(self):
        for log in [[], ["Running tests/a", "test a ... ok"],
                    ["Running tests/a", "test result: ok. 1 passed; 0 failed; 0 ignored;"]]:
            self.assertTrue(parse(log)[1])


if __name__ == "__main__":
    unittest.main()
