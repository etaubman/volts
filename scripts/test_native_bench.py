"""Negative controls for the native loopback workload validator."""
import unittest

from native_bench import NS, audit, distribution, expected
from check_native_costs import check_costs


class Controls(unittest.TestCase):
    def setUp(self):
        self.plan = dict(rows=2, rate=100, readers=1, codec="sbe", replay=False,
                         floor="APPLIED", sampleEvery=0)
        self.stats = dict(generation=1, fingerprint="test", committedOffset=2,
                          sowRows=2, slowReaders=0, heldBytes=0, replayRows=0,
                          liveRows=2, sbeInputs=2, jsonInputs=0, protobufInputs=0,
                          jsonConversions=0)
        self.raw = dict(codec="sbe", protocol="flux.sbe.v1", generation=1,
                        fingerprint="test", baseNs=0, samples=[],
                        receipts=[], readers=[dict(reader=0, markers=[], rows=[], bytes=[40, 80])],
                        publisherBytes=[80, 40], generationCpuNs=1, serializationCpuNs=2, clientCpuNs=3)
        for i in (1, 2):
            due = (i - 1) * NS // 100
            self.raw["receipts"].append(dict(id=i, offset=i, version=i, duplicate=False, floor="APPLIED",
                                             dueNs=due, sendNs=due+1, ackNs=due+2))
            self.raw["readers"][0]["rows"].append(dict(offset=i, version=i, dseq=i,
                receiveNs=due+2, key=expected(i)["symbol"], data=expected(i)))
        self.assertEqual(self.errors(), [])

    def errors(self):
        return audit(self.plan, self.raw, self.stats)

    def test_duplicate_replacing_missing_id(self):
        rows = self.raw["readers"][0]["rows"]
        rows[0] = rows[1]
        self.assertIn("delivery identity", self.errors())

    def test_duplicate_receipt(self):
        self.raw["receipts"][0]["duplicate"] = True
        self.assertIn("receipt identity", self.errors())

    def test_wrong_nonkey(self):
        self.raw["readers"][0]["rows"][0]["data"]["eventTime"] = "0"
        self.assertIn("business fields", self.errors())

    def test_written_is_not_durable(self):
        self.plan["floor"] = "DURABLE"
        for receipt in self.raw["receipts"]:
            receipt["floor"] = "WRITTEN"
        self.assertEqual(self.errors(), ["unsafe receipt"])

    def test_conversion(self):
        self.stats["jsonConversions"] = 1
        self.assertIn("hidden JSON conversion", self.errors())

    def test_missing_reader(self):
        self.raw["readers"].clear()
        self.assertIn("missing reader", self.errors())

    def test_underdrive(self):
        for field in ("sendNs", "ackNs"):
            self.raw["receipts"][1][field] += NS
        self.raw["readers"][0]["rows"][1]["receiveNs"] += NS
        self.assertEqual(self.errors(), ["under-driven generator"])

    def test_missing_evidence(self):
        self.raw["receipts"].clear()
        self.assertIn("receipt denominator", self.errors())

    def test_wrong_cut(self):
        self.plan["replay"] = True
        self.stats.update(liveRows=0, replayRows=2)
        self.raw["replayStartNs"] = 0
        self.raw["readers"][0]["markers"] = [["REPLAY_BEGIN", 2], ["REPLAY_END", 1]]
        self.assertIn("replay cut", self.errors())

    def test_exact_tails(self):
        metrics = distribution([0, 1_000_000, 1_000_001, 20_000_000])
        self.assertEqual(metrics["over1ms"], 2)
        self.assertEqual(metrics["over10ms"], 1)
        self.assertEqual(metrics["p99Ns"], 20_000_000)


class MicroControls(unittest.TestCase):
    def test_adverse_rounds_are_visible(self):
        rows = []
        for codec in ("Sbe", "Protobuf"):
            for i, pair in enumerate(("AA", "AB", "BA", "AB", "BA", "AB")):
                for arm in pair:
                    rows.append(dict(phase=f"validate-{codec}-{i}-{pair}",
                                     arm="json" if arm == "A" else codec,
                                     operations=100000, allocations=0,
                                     thread_cpu_ns=100 if arm == "A" else 85))
            rows.append(dict(phase="bound-read", arm=codec, operations=1000000, allocations=0))
        self.assertEqual(check_costs(rows)["issues"], [])
        rows[3]["thread_cpu_ns"] = 86
        self.assertEqual(len(check_costs(rows)["issues"]), 1)
        self.assertGreater(len(check_costs(rows[:-2])["issues"]), 1)


if __name__ == "__main__":
    unittest.main()
