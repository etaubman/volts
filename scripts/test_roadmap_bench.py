"""Negative controls for the paired benchmark report checks."""
import unittest
import roadmap_bench as bench


class RoadmapChecks(unittest.TestCase):
    def test_tail_accepts_exactly_one_percent_but_rejects_one_more(self):
        s = dict(drainDebt=0, validSamples=1000, acked=100, worstReaderValidSamples=100,
                 over400us=10, worstReaderOver400us=1)
        self.assertTrue(bench.tail_pass(s, 400))
        self.assertFalse(bench.tail_pass(dict(s, worstReaderOver400us=2), 400))
        self.assertFalse(bench.tail_pass(dict(s, over400us=11), 400))
        with self.assertRaises(ValueError):
            bench.tail_pass(dict(s, drainDebt=1), 400)

    def test_reader_evidence_requires_every_connection(self):
        sub = "[batch-rx] stress-bench-sub\n"
        replay = "[batch-rx] stress-bench-replay\n"
        bench.check_reader("r0", "")
        bench.check_reader("p10", sub * 10)
        bench.check_reader("replay", replay * 5)
        for case, log in (("p10", sub * 9), ("r0", sub), ("replay", sub * 5), ("v1", "")):
            with self.assertRaises(ValueError):
                bench.check_reader(case, log)

    def test_polling_requires_the_right_clock_and_reader_count(self):
        flags = dict(VOLTS_BENCH_LOCAL_US="22", VOLTS_BENCH_READ_LOOPS="2")
        clock = "[pacer] 1 local reactors at 22us\n"
        reader = "[receiver] 1 dedicated read loops\n"
        bench.check_profile("p1", flags, reader + 3 * clock, {})
        for case, log in [("p10", reader + 3 * clock), ("p1", reader + 2 * clock),
                          ("p1", reader + 3 * clock.replace("22us", "30us"))]:
            with self.assertRaises(ValueError):
                bench.check_profile(case, flags, log, {})

    def test_equal_work_requires_exact_receipts_and_a_probe_marker(self):
        flags = dict(VOLTS_BENCH_FIXED_PER_PUBLISHER="2048")
        line = "[fixed] 2048 messages per publisher"
        step = dict(acked=8192)
        report = dict(cases=[dict(details=dict(steps=[step]))])
        bench.check_profile("j1", flags, line, report)
        bench.check_profile("p1", flags, "", {})
        bench.check_profile("replay", flags, "", {})
        with self.assertRaises(ValueError):
            bench.check_profile("j1", flags, "", report)
        step["acked"] -= 1
        with self.assertRaises(ValueError):
            bench.check_profile("r0", flags, line, report)

    def test_strict_cases_are_explicit_and_isolated(self):
        self.assertEqual(len(bench.DEFAULT_CASES), 8)
        for readers in (1, 10):
            case = f"d{readers}"
            plain = f"j{readers}"
            self.assertNotIn(case, bench.DEFAULT_CASES)
            self.assertEqual(bench.case_flags(case), {"VOLTS_BENCH_STRICT": "1"})
            self.assertEqual(bench.case_flags(plain), {})
            self.assertEqual(bench.scenario(case), f"ramp.durable.{readers}sub")
            self.assertEqual(bench.TARGETS[case], bench.TARGETS[plain])
            marker = f"[ramp] mode=durable subs={readers} strict=true receipt audit enabled"
            report = dict(environment=dict(rampReceiptAudit=dict(strict=True)))
            bench.check_profile(case, {}, marker, report)
            with self.assertRaises(ValueError):
                bench.check_profile(case, {}, marker.replace("true", "false"), report)
            report["environment"]["rampReceiptAudit"]["strict"] = False
            with self.assertRaises(ValueError):
                bench.check_profile(case, {}, marker, report)

    def test_strict_requires_complete_wal_progress(self):
        sync = dict(isFenced=False, syncFailures=0, syncedThrough=42, writtenThrough=42,
                    submittedThrough=42, appendedThrough=42)
        bench.check_sync(sync, 42, True)
        bench.check_sync(dict(sync, syncedThrough=41), 42, False)
        for key in ("syncedThrough", "writtenThrough", "submittedThrough", "appendedThrough"):
            with self.assertRaises(ValueError):
                bench.check_sync(dict(sync, **{key: 41}), 42, True)
        for change in (dict(isFenced=True), dict(syncFailures=1)):
            with self.assertRaises(ValueError):
                bench.check_sync(dict(sync, **change), 42, True)

    def test_incomplete_and_late_replay(self):
        r = dict(corrupted=0, duplicates=0, gaps=0, out_of_order=0, postEndFrames=0,
                 error=None, expected=5000, preEndFrames=5000, frames=5000, first_offset=45001,
                 last_offset=50000, replay_end_ms=1.0, validated_ms=2.0, ms=102.0)
        self.assertEqual(bench.replay_rates([r]*5), dict(value=5e6, validated=2.5e6))
        for changes in (dict(corrupted=1), dict(postEndFrames=1), dict(frames=4999),
                        dict(validated_ms=.95), dict(replay_end_ms=0)):
            with self.assertRaises(ValueError):
                bench.replay_rates([r]*4 + [dict(r, **changes)])

    def test_receipt_downgrade_and_delivery_shortfall(self):
        audit = dict(invalidReceipt=0, invalidId=0, duplicateId=0, malformed=0,
                     brokerErrors=0, probeErrors=0, strict=False, applied=0, written=21, durable=9)
        s = dict(offered_rate=0, acked=30, intended=30, submitted=30, published=30,
                 validSamples=300, observed=300, drained=300, min_reader_samples=30,
                 refused=0, unresolved=0, errors=0, drops=0, gaps=0, duplicates=0,
                 mismatched=0, broker_rejected=0, actualDurationSecs=1, achievedIngressRate=30,
                 receiptAudit=audit)
        self.assertEqual(bench.check_step(s, 10, True, 0, 1), 30)
        strict = dict(audit, strict=True, written=0, durable=30)
        self.assertEqual(bench.check_step(dict(s, receiptAudit=strict), 10, True, 0, 1,
                                          strict=True), 30)
        for changes in (dict(strict=False), dict(written=1, durable=29),
                        dict(written=-1, durable=31), dict(probeErrors=1)):
            with self.assertRaises(ValueError):
                bench.check_step(dict(s, receiptAudit=dict(strict, **changes)),
                                 10, True, 0, 1, strict=True)
        with self.assertRaises(ValueError):
            bench.check_step(dict(s, receiptAudit=strict), 10, True, 0, 1)
        for changes in (dict(receiptAudit=dict(audit, applied=1, written=20)),
                        dict(observed=299), dict(min_reader_samples=29), dict(intended=31),
                        dict(receiptAudit=dict(audit, duplicateId=1))):
            with self.assertRaises(ValueError):
                bench.check_step(dict(s, **changes), 10, True, 0, 1)


if __name__ == "__main__":
    unittest.main()
