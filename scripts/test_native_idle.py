"""J2 negative controls. These synthetic records cannot qualify a run."""
import copy
import unittest

from native_idle import check_idle, schedule


class Idle(unittest.TestCase):
    def test_schedule(self):
        trials = list(schedule(["r0", "v10"], 3, 42))
        self.assertEqual(trials, list(schedule(["r0", "v10"], 3, 42)))
        for case in ("r0", "v10"):
            sides = "".join(t["side"] for t in trials if t["case"] == case)
            self.assertIn(sides, ("AAABBAAB", "AABAABBA"))
        for invalid in (["j1"], ["r0", "r0"], ["d10"], []):
            with self.assertRaises(ValueError):
                list(schedule(invalid, 3, 42))

    def test_real_binding_and_lifetime_required(self):
        reg = dict(allowBinds=True, protobuf=True, layouts=1, binds=2, bindDenied=0, bindMismatch=0,
                   otherBindErrors=0, invalidatedHandles=0, invalidBinaryFrames=0, invalidBinaryRecords=0)
        topic = dict(fingerprint="fixture", generation=1, committedOffset=0, sbeInputs=0, protobufInputs=0,
                     jsonInputs=0, liveRows=0, replayRows=0)
        sample = dict(registry=reg, topic=topic)
        profile = "flux.sbe.v1"
        sessions = ["first", "second"]
        bounds = [dict(principal="idle", protocol=profile, session=s,
                       bound=dict(op="BOUND", topic="quotes", journaled=False, generation=1,
                                  fingerprint="fixture", topicHandle=i)) for i, s in enumerate(sessions, 1)]
        proof = dict(brokerPid=123, protocol=profile, bindings=bounds, confirmed=sessions,
                     before=sample, after=copy.deepcopy(sample))

        def verify(row, n=2):
            check_idle(row, {"brokerPid": 123}, "sbe", n, "fixture")

        verify(proof)
        for path, value in [
            (("brokerPid",), 124), (("confirmed",), ["first"]), (("bindings", 1, "session"), "first"),
            (("bindings", 0, "principal"), None), (("bindings", 1, "protocol"), "flux.json.v1"),
            (("bindings", 0, "bound", "fingerprint"), "new"), (("bindings", 0, "bound", "topicHandle"), 0),
            (("before", "registry", "binds"), 0), (("after", "registry", "invalidatedHandles"), 1),
            (("after", "topic", "sbeInputs"), 1), (("before", "topic", "liveRows"), 1)]:
            changed = copy.deepcopy(proof)
            part = changed
            for key in path[:-1]:
                part = part[key]
            part[path[-1]] = value
            with self.subTest(path=path), self.assertRaises(ValueError):
                verify(changed)
        with self.assertRaises(ValueError):
            verify(proof, 0)
        for side in ["before", "after"]:
            proof[side]["registry"]["binds"] = 0
        verify(dict(proof, bindings=[], confirmed=[]), 0)


if __name__ == "__main__":
    unittest.main()
