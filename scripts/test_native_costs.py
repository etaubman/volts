"""The selected validation denominator applies to every arm of both codecs."""
import unittest

from check_native_costs import check_costs


def rows(operations):
    for codec in ("Sbe", "Protobuf"):
        for index, pair in enumerate(("AA", "AB", "BA", "AB", "BA", "AB")):
            for arm in pair:
                yield {"phase": f"validate-{codec}-{index}-{pair}", "arm": "json" if arm == "A" else codec,
                       "thread_cpu_ns": "100" if arm == "A" else "85", "allocations": "0",
                       "operations": str(operations)}
        yield {"phase": "bound-read", "arm": codec, "allocations": "0", "operations": "1000000"}


class ValidationCounts(unittest.TestCase):
    def test_smoke_and_million_are_distinct(self):
        for n in (100_000, 1_000_000):
            million = n == 1_000_000
            self.assertEqual(check_costs(rows(n), million=million)["issues"], [])
            self.assertTrue(check_costs(rows(n), million=not million)["issues"])
            for i in (0, 3, 17):
                mixed = list(rows(n))
                mixed[i]["operations"] = "100000" if million else "1000000"
                issues = check_costs(mixed, million=million)["issues"]
                self.assertEqual(issues, [mixed[i]["phase"] + ": incomplete CPU or denominator"])


if __name__ == "__main__":
    unittest.main()
