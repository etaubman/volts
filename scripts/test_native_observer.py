"""Exercise matched-stage evidence and confirmation controls without a broker."""
import csv
import io
import json
from pathlib import Path
import tempfile
import unittest

from native_bench import NS, PROTOCOL, expected, write_json
from native_observer import HISTOGRAM, STAGES, analyze, audit, check_trace, schedule, thresholds


def trace(n):
    return dict(tracesCompleted=n, droppedUnmatched=0, unmatchedFlushes=0, offsetBindCollisions=0,
                perStage=[dict(stage=name, latency=dict(samples=n, **dict.fromkeys(HISTOGRAM, n)))
                          for name in STAGES], worstOutlierNs=n, worstOutlierStage=STAGES[0])


class Observer(unittest.TestCase):
    def test_sampling_phase_and_untraced_confirmation(self):
        self.assertEqual(check_trace(trace(3), 5, 2), 3)
        self.assertEqual(check_trace(trace(0), 5, 0), 0)
        with self.assertRaisesRegex(ValueError, "completed"):
            check_trace(trace(3), 5, 0)
        with self.assertRaisesRegex(ValueError, "completed"):
            check_trace(trace(2), 5, 2)

    def test_duplicate_or_missing_stage(self):
        sample = trace(3)
        sample["perStage"][0] = sample["perStage"][1]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            check_trace(sample, 6, 2)
        sample = trace(3)
        sample["perStage"][0]["latency"]["samples"] = 0
        with self.assertRaisesRegex(ValueError, "sample count"):
            check_trace(sample, 6, 2)

    def test_dropped_stage_and_inconsistent_histogram(self):
        for key in ("droppedUnmatched", "offsetBindCollisions", "unmatchedFlushes", "worstOutlierNs"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                sample = trace(2)
                sample[key] = 1
                check_trace(sample, 4, 2)
        sample = trace(2)
        sample["perStage"][0]["latency"]["p50_ns"] = 30
        with self.assertRaisesRegex(ValueError, "histogram"):
            check_trace(sample, 4, 2)


class Packet(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        dims = dict(rows=2, rate=1, readers=2, every=2)
        plans = schedule(**dims)
        write_json(self.out / "manifest.json", dict(dimensions=dims, plan=plans, fingerprint="test"))
        for i, plan in enumerate(plans):
            folder = self.out / f"{i:03}"
            folder.mkdir()
            codec, interval = plan["codec"], plan["brokerSampleEvery"]
            client = ["driver", "--codec", codec, "--rows", "2", "--rate", "1", "--readers", "2",
                      "--sample-every", "0"]
            write_json(folder / "plan.json", dict(plan, client=client,
                       brokerEnv={"VOLTS_STAGE_TRACE_SAMPLE_EVERY": str(interval)}))
            initial = dict(committedOffset=0, fingerprint="test", generation=1, codec="sbe",
                           matchedStageTrace=trace(0))
            final = dict(initial, committedOffset=2, sowRows=2, slowReaders=0, heldBytes=0,
                         replayRows=0, liveRows=4, sbeInputs=0, jsonInputs=0, protobufInputs=0,
                         jsonConversions=0, matchedStageTrace=trace(int(bool(interval))))
            final[codec + "Inputs"] = 2
            before = dict(cpuNs=10, userTicks=1, systemTicks=1)
            counters = dict(initial=initial, final=final, before=before,
                            after=dict(before, cpuNs=100 + i))
            write_json(folder / "counters.json", counters)
            receipts = [dict(id=j+1, offset=j+1, version=j+1, duplicate=False, floor="APPLIED",
                             dueNs=j*NS, sendNs=j*NS+1, ackNs=j*NS+2) for j in range(2)]
            readers = []
            for reader in range(2):
                rows = [dict(offset=j+1, dseq=j+1, version=j+1, data=expected(j+1),
                             key=expected(j+1)["symbol"], receiveNs=j*NS+t+reader)
                        for j, t in enumerate((150000, 400000))]
                readers.append(dict(reader=reader, bytes=[20, 80], rows=rows, markers=[]))
            write_json(folder / "raw.json", dict(codec=codec, protocol=PROTOCOL[codec], generation=1,
                       fingerprint="test", baseNs=0, samples=[], receipts=receipts, readers=readers,
                       replayStartNs=None, generationCpuNs=1, serializationCpuNs=1,
                       clientCpuNs=7, publisherBytes=[80, 20]))
            write_json(folder / "audit.json", analyze(folder, plan, "test"))

    def test_strict_counts_and_signed_cost(self):
        report = audit(self.out)
        self.assertEqual(report["invalid"], [])
        for group in report["comparisons"].values():
            self.assertEqual(group["brokerCpuNs"]["sampledMinusBaseline"], 1)
            self.assertEqual(group["brokerCpuNs"]["sampledMinusConfirmation"], -1)
        out = io.StringIO()
        thresholds(report, out)
        rows = list(csv.DictReader(io.StringIO(out.getvalue())))
        self.assertEqual(len(rows), 24)
        self.assertEqual([r["over150us"] for r in rows[1:4]], ["1", "2", "3"])
        self.assertEqual([r["over400us"] for r in rows[1:4]], ["0", "1", "1"])

    def test_missing_confirmation_withholds_comparison(self):
        (self.out / "002/raw.json").unlink()
        result = audit(self.out)
        self.assertEqual(result["invalid"], [2])
        self.assertEqual(result["comparisons"]["sbe"], {"invalidTrials": [2], "withheld": True})

    def test_original_failure_survives_reaudit(self):
        write_json(self.out / "004/audit.json", {"invalid": ["under-driven generator"]})
        result = audit(self.out)
        self.assertTrue(result["comparisons"]["protobuf"]["withheld"])
        self.assertIn("under-driven generator", result["trials"][4]["invalid"])

    def test_changed_schedule_and_trace_options(self):
        path = self.out / "001/plan.json"
        data = json.loads(path.read_text())
        data["brokerEnv"]["VOLTS_STAGE_TRACE_SAMPLE_EVERY"] = "0"
        write_json(path, data)
        self.assertEqual(audit(self.out)["invalid"], [1])
        path = self.out / "manifest.json"
        data = json.loads(path.read_text())
        data["plan"].pop()
        write_json(path, data)
        with self.assertRaisesRegex(ValueError, "trial order"):
            audit(self.out)


if __name__ == "__main__":
    unittest.main()
