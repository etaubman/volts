"""Synthetic S15 packet tests. No generated samples are release evidence."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from check_native_release import ROLES, check, matrix, template, validate_report, variants

PLAN = matrix()


def idle_proof(n):
    profile = "flux.sbe.v1"
    sample = dict(registry=dict(allowBinds=True, protobuf=True, layouts=1, binds=n, bindDenied=0,
                  bindMismatch=0, otherBindErrors=0, invalidatedHandles=0, invalidBinaryFrames=0,
                  invalidBinaryRecords=0), topic=dict(fingerprint="a"*64, generation=1,
                  committedOffset=0, sbeInputs=0, protobufInputs=0, jsonInputs=0, liveRows=0, replayRows=0))
    ids = [f"session-{i}" for i in range(n)]
    bindings = [dict(session=sid, protocol=profile, principal="idle",
                bound=dict(op="BOUND", topic="quotes", journaled=False, generation=1,
                           fingerprint="a"*64, topicHandle=i+1)) for i, sid in enumerate(ids)]
    return dict(protocol=profile, brokerPid=100, before=sample, after=sample, bindings=bindings, confirmed=ids)


def desk_users(n, *, paint=False):
    samples = []
    for i in range(n):
        entry = dict(userId=f"user-{i}", ageUs=[[10000, 1187], [500000, 1], [710000, 12]],
                     intervals=1200, missing=0)
        if paint:
            entry.update(confirmedPaint=True)
        else:
            entry.update(eligible=500000 // n, delivered=500000 // n, unauthorized=0,
                         expectedProtectedSha256="a"*64, deliveredProtectedSha256="a"*64,
                         expectedWindowSha256="b"*64, observedWindowSha256="b"*64)
        samples.append(entry)
    return samples


def arm(name, variant, label):
    spec = PLAN.get(name, {})
    case = name.split("-")[-1]
    readers = int(spec.get("readers", "0"))
    comparison = spec.get("comparison")
    roles = ROLES.get(comparison, ("native-json", "json-to-sbe") if case == "JSON" else
                      ("native-sbe", "sbe-to-json"))
    role = roles[int(label == "B")]
    n = 30000000
    if case in ("p1", "p10") or name.startswith("SBE-scale-"):
        n = 6000000
    elif case == "replay" and not name.startswith("SBE-stress-"):
        n = 25000
    floor = {"j1": "WRITTEN", "j10": "WRITTEN", "d1": "DURABLE", "d10": "DURABLE"}.get(case, "APPLIED")
    delivered = [n] * readers
    if name == "SBE-stress-filter":
        delivered = [n * int(variant) // 100] * readers
    json_readers = 10 if role in ("native-json", "sbe-to-json") else 0
    if role == "mixed":
        json_readers = int(case) // 10
    evidence = {}
    if comparison == "U1":
        evidence = dict(userEvidence=desk_users(readers), timelineSha256="c"*64, trialId=f"{name}-{variant}-{label}")
    if comparison == "J2":
        evidence = dict(brokerPid=100, idleCodec="sbe", idleFingerprint="a"*64,
                        idleProof=idle_proof(int(role == "bound-idle")))
    return {
        **evidence, "arm": label, "environment": "test-only", "role": role, "variant": variant, "auditExact": True,
        "binary": {"base": "baseBroker", "excluded": "excludedBroker"}.get(role, "broker"),
        "scheduled": n, "acked": n, "accepted": n, "delivered": delivered.copy(), "eligible": delivered,
        "requested": floor, "achieved": floor, "floorErrors": 0, "negotiated": floor, "recovered": True,
        "syncedThrough": n, "lastOffset": n, "idleBindings": int(role == "bound-idle"),
        "fullRate": True, "invalid": [], "jsonBusinessDecodes": 0, "operations": 1000000,
        "valid": 1000000, "borrowedReadAllocations": 0, "cpuNs": 100 if label == "A" else 85,
        "combinedCpuNs": 100 if label == "A" else 85, "wsBytes": 100 if label == "A" else 80,
        "seconds": 300 if comparison == "U1" else 30, "warmupSeconds": 60, "publishers": 4,
        "late400": [n // 100] * readers, "warmupRate": 10000, "calibratedRate": 250000,
        "pooledP99Ns": 400000, "worstP99Ns": 400000, "worstP999Ns": 800000,
        "elapsedNs": 10000000, "endMarkers": 5, "passes": [5000] * 5,
        "selectivityPercent": int(variant) if name == "SBE-stress-filter" else 100,
        "keys": int(variant.split("-")[1]) if name == "SBE-stress-keys" else 100,
        "jsonReaders": json_readers, "conversions": 3, "cacheHits": 1, "blockedReaders": 1,
        "reconciled": True, "rssPeak": 1000, "outstanding": 0, "drainNs": 0,
        "users": readers, "authenticatedSockets": readers, "protected": 6000000, "market": 15000000,
        "expectedProtected": 500000, "deliveredProtected": 500000, "windowsExact": True,
        "modelP99Us": 500000, "staleIndicator": True, "boundedQueues": True,
    }


def report(name):
    row = {"planned": 1, "observed": 1, "status": "pass", "invalid": [],
           "command": "test-only", "environment": "test-only", "signedOffBy": "test-only"}
    if name == "browser-render":
        row.update(planned=600000, observed=600000, timings=600000, renderedUsers=500,
                   userEvidence=desk_users(500, paint=True), timelineSha256="c"*64,
                   seconds=300, trialId="SBE-desk-500-steady-B",
                   fullRate=True, confirmedPaint=True, renderP99Us=500000)
    elif name == "SBE-soak":
        row.update(seconds=86400, minuteSamples=1440, hourHistograms=24, mix="test-only", stableRate=10,
                   steadyPercent=60, peakPercent=90, hourlyPeaks=24, peakSeconds=300,
                   injections={"2": "reconnect", "6": "slow", "12": "restart", "18": "mismatch"},
                   ledgerRecovered=True, boundedQueues=True, unexplainedGrowth=False)
    elif name == "fixed-quote" or name in PLAN:
        orders = ("AA", "AB") if name.startswith("SBE-desk-") else ("AA", "AB", "BA", "AB", "BA", "AB")
        pairs = [{"variant": v, "arms": [arm(name, v, c) for c in order]} for v in variants(name) for order in orders]
        row.update(planned=len(pairs), observed=len(pairs), pairs=pairs, first="AB", seed=42, noiseAccepted=True)
    return row


class Checklist(unittest.TestCase):
    def test_plan(self):
        self.assertEqual(Counter(item["comparison"] for item in PLAN.values()),
                         {"J0": 10, "J1": 10, "J2": 10, "N0": 10, "N1": 24, "M1": 5, "N2": 2, "U1": 4, "mixed": 1})
        self.assertEqual({item["state"] for item in PLAN.values()}, {"NOT RUN"})
        self.assertEqual(PLAN["SBE-soak"]["readers"], "declared mix")
        self.assertTrue(PLAN.keys() <= template()["reports"].keys())
        self.assertFalse(any("micro-" in name for name in PLAN))

    def bad_rows(self, name, *changes):
        for bad in changes:
            with self.subTest(name=name, bad=bad), self.assertRaises(ValueError):
                validate_report(name, {**report(name), **bad}, PLAN.get(name))

    def bad_arms(self, name, *changes):
        for bad in changes:
            trial = report(name)
            for pair in trial["pairs"][1:]:
                for a in pair["arms"]:
                    if a["arm"] == "B":
                        a.update(bad)
            with self.subTest(name=name, bad=bad), self.assertRaises(ValueError):
                validate_report(name, trial, PLAN.get(name))

    def test_incomplete_or_noisy(self):
        self.bad_rows("SBE-J0-r0", {"observed": 2}, {"planned": 0}, {"invalid": ["under-driven"]},
                      {"noiseAccepted": False}, {"status": "blocked"}, {"status": "unsupported"},
                      {"planned": 5, "observed": 5, "pairs": report("SBE-J0-r0")["pairs"][:-1]})
        self.bad_arms("SBE-J0-d1", {"acked": 1}, {"fullRate": False}, {"delivered": []}, {"achieved": "WRITTEN"},
                      {"syncedThrough": 1}, {"environment": "other host"}, {"arm": "A"}, {"invalid": ["duplicate"]},
                      {"floorErrors": 1}, {"recovered": False}, {"auditExact": False})
        self.bad_arms("SBE-J1-v1", {"seconds": 29}, {"binary": "excludedBroker"})
        self.bad_arms("SBE-J2-v1", {"idleBindings": 0}, {"idleProof": idle_proof(0)},
                      {"idleCodec": "protobuf"}, {"brokerPid": 101})
        self.bad_arms("SBE-J0-replay", {"passes": [5000] * 4}, {"endMarkers": 4}, {"elapsedNs": 11000000})
        # Memory replay has neither a scheduled publish count nor a new ACK.
        trial = report("SBE-J0-replay")
        for pair in trial["pairs"]:
            for a in pair["arms"]:
                for field in ("acked", "scheduled", "accepted", "requested", "achieved"):
                    del a[field]
        validate_report("SBE-J0-replay", trial, PLAN["SBE-J0-replay"])
        self.bad_arms("SBE-J0-r0", {"acked": 29000000, "scheduled": 29000000, "accepted": 29000000})

    def test_benefit_and_pacing(self):
        self.bad_arms("fixed-quote", {"cpuNs": 86}, {"jsonBusinessDecodes": 1}, {"borrowedReadAllocations": 1})
        self.bad_arms("SBE-N1-p10", {"combinedCpuNs": 86}, {"wsBytes": 81}, {"late400": [60001] * 10},
                      {"worstP99Ns": 400001}, {"worstP999Ns": 880001}, {"calibratedRate": 249999})
        self.bad_arms("SBE-scale-16", {"delivered": [6000000] * 10}, {"publishers": 1})
        trial = report("SBE-N1-p10")
        for pair in trial["pairs"]:
            for a in pair["arms"]:
                a.update(combinedCpuNs=100, stableSeconds=300, sustainableRate=115 if a["arm"] == "B" else 100)
        validate_report("SBE-N1-p10", trial, PLAN["SBE-N1-p10"])

    def test_mixed_and_stress(self):
        self.bad_arms("SBE-mix-0", {"jsonBusinessDecodes": 1})
        self.bad_arms("SBE-mix-10", {"jsonReaders": 10}, {"boundedQueues": False}, {"conversions": 0})
        self.bad_arms("SBE-bridge-SBE", {"jsonReaders": 0}, {"role": "json-to-sbe"})
        self.bad_arms("SBE-bridge-JSON", {"jsonReaders": 10})
        self.bad_arms("SBE-stress-filter", {"delivered": [30000000] * 10}, {"outstanding": 1})
        self.bad_arms("SBE-stress-keys", {"keys": 50})
        self.bad_arms("SBE-stress-pressure", {"blockedReaders": 0}, {"reconciled": False})
        trial = report("SBE-stress-keys")
        pairs = trial["pairs"][:6]
        self.bad_rows("SBE-stress-keys", {"pairs": pairs, "planned": 6, "observed": 6})

    def test_stress_oracles_match_per_reader(self):
        for name in ("SBE-stress-tls", "SBE-stress-keys", "SBE-stress-filter"):
            trial = report(name)
            # Even matching arms cannot silently drop all but one eligible event.
            for pair in trial["pairs"]:
                if name.endswith("filter") and pair["variant"] != "100":
                    continue
                for a in pair["arms"]:
                    a.update(eligible=[1] * 10, delivered=[1] * 10)
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "all-events"):
                validate_report(name, trial, PLAN[name])

        for name in ("SBE-stress-filter", "SBE-stress-churn", "SBE-stress-pressure"):
            trial = report(name)
            pair = next(pair for pair in trial["pairs"] if pair["arms"][1]["arm"] == "B"
                        and (not name.endswith("filter") or pair["variant"] == "50"))
            for a in pair["arms"]:
                a["eligible"][0] = a["delivered"][0] = 0
            # A reader may have zero eligible events. The oracle must still
            # distinguish a different reader losing the same number of events.
            validate_report(name, trial, PLAN[name])
            candidate = pair["arms"][1]
            for key in ("eligible", "delivered"):
                candidate[key].reverse()
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "unmatched duration or work"):
                validate_report(name, trial, PLAN[name])
        all_revoked = report("SBE-stress-churn")
        for pair in all_revoked["pairs"]:
            for a in pair["arms"]:
                a.update(eligible=[0] * 10, delivered=[0] * 10)
        validate_report("SBE-stress-churn", all_revoked, PLAN["SBE-stress-churn"])

    def test_mixed_and_bridge_require_equal_trace_and_floor(self):
        for name in ("SBE-mix-50", "SBE-bridge-JSON", "SBE-bridge-SBE"):
            self.bad_arms(name, {"scheduled": 1, "accepted": 1, "acked": 1, "delivered": [1] * 10},
                          {"requested": "WRITTEN", "achieved": "WRITTEN"})
            # A higher achieved level still satisfies the original requested floor.
            trial = report(name)
            trial["pairs"][1]["arms"][1]["achieved"] = "WRITTEN"
            validate_report(name, trial, PLAN[name])

    def test_paced_quantiles_are_monotonic(self):
        for name in ("SBE-J0-p1", "SBE-N1-p10", "SBE-scale-16"):
            self.bad_arms(name, {"worstP999Ns": 399999})
            trial = report(name)
            trial["pairs"][1]["arms"][1]["worstP999Ns"] = 400000
            validate_report(name, trial, PLAN[name])

    def test_soak_and_desk(self):
        self.bad_rows("SBE-soak", {"seconds": 86399}, {"hourlyPeaks": 23}, {"injections": {}},
                      {"ledgerRecovered": False}, {"unexplainedGrowth": True}, {"minuteSamples": 1439})
        self.bad_rows("support-checklist", {"signedOffBy": ""})
        self.bad_rows("browser-render", {"confirmedPaint": False}, {"fullRate": False}, {"timings": 2},
                      {"renderedUsers": 499}, {"renderP99Us": 500001})
        self.bad_arms("SBE-desk-25", {"authenticatedSockets": 24}, {"users": 500}, {"market": 14999999},
                      {"staleIndicator": False}, {"deliveredProtected": 1}, {"modelP99Us": 500001})

    def test_desk_per_user_evidence(self):
        for field, replacement in [
            ("delivered", 19999), ("unauthorized", 1), ("missing", 1), ("userId", "user-1"),
            ("observedWindowSha256", "3" * 64), ("deliveredProtectedSha256", "4" * 64),
            ("ageUs", [[500001, 1200]]), ("ageUs", [[250000, 1199]]),
        ]:
            trial = report("SBE-desk-25")
            users = trial["pairs"][1]["arms"][1]["userEvidence"]
            users[0][field] = replacement
            if field == "delivered":
                users[1]["delivered"] += 1  # unchanged aggregate
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_report("SBE-desk-25", trial, PLAN["SBE-desk-25"])
        self.bad_arms("SBE-desk-25", {"timelineSha256": "0"*64})
        rendered = report("browser-render")
        rendered["userEvidence"][120]["confirmedPaint"] = False
        with self.assertRaises(ValueError):
            validate_report("browser-render", rendered)
        rendered = report("browser-render")
        rendered["userEvidence"][20]["ageUs"] = [[1, 1187], [500001, 13]]
        with self.assertRaises(ValueError):
            validate_report("browser-render", rendered)

    def test_packet_artifact_and_desk_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def save(name, value):
                data = json.dumps(value).encode()
                (root / name).write_bytes(data)
                return {"path": name, "sha256": hashlib.sha256(data).hexdigest()}

            packet = template()
            packet.update(revision="a" * 40)
            for name in packet["artifacts"]:
                packet["artifacts"][name] = save(name, name)
            for name in packet["reports"]:
                trial = report(name)
                trial.update(id=name, revision=packet["revision"], raw=save(name + ".log", name),
                             artifacts={k: ref["sha256"] for k, ref in packet["artifacts"].items()})
                packet["reports"][name] = save(name, trial)
            save("checklist", packet)

            def inspect():
                return check(root / "checklist")

            complete = inspect()
            self.assertTrue(complete["deskReadyForReview"], complete["blockers"])
            self.assertEqual(complete["matrix"]["complete"], 76)
            self.assertFalse(complete["productionApproved"])
            browser = json.loads((root / "browser-render").read_text())
            original = browser["trialId"]
            browser["trialId"] = "unrelated-recording"
            packet["reports"]["browser-render"] = save("browser-render", browser)
            save("checklist", packet)
            self.assertFalse(inspect()["deskReadyForReview"])
            self.assertTrue(inspect()["standaloneReadyForReview"])
            browser["trialId"] = original
            packet["reports"]["browser-render"] = save("browser-render", browser)
            save("checklist", packet)
            (root / "SBE-desk-500.log").unlink()
            self.assertTrue(inspect()["standaloneReadyForReview"])
            self.assertFalse(inspect()["deskReadyForReview"])
            (root / "broker").write_bytes(b"drift")
            self.assertFalse(inspect()["standaloneReadyForReview"])
            save("broker", "broker")
            (root / "SBE-J0-r0").unlink()
            self.assertFalse(inspect()["standaloneReadyForReview"])
            save("checklist", template())
            self.assertEqual(len(inspect()["matrix"]["pending"]), 76)


if __name__ == "__main__":
    unittest.main()
