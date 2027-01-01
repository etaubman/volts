#!/usr/bin/env python3
"""Audit the supplied S15 standalone evidence plan. Deployment needs human review."""
import argparse
import csv
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
from statistics import median
import sys

MATRIX = Path(__file__).resolve().parents[1] / "spec/sbe/v1/s15-experiments.csv"
MATRIX_SHA = "a4b50c9f3db55bfcc22a71243b07b17d4ba2fb28684e11b00ecb78f95b927fb2"
# VOLTS Performance 05–15 SHA256SUMS. Verify the scoped transcription against
# both original tables. The package is unnecessary for normal offline audits.
SOURCES = {
    "testing/Experiments.csv": "68cf54b388f1c4e55b7b425e534d114005c6a9a59263caf314c160e9a61d4697",
    "SBE/verification/Experiments.csv": "34ebd72c5043c78c099d7f6a4b7f2ad5b8f4a539c4df7b6873e2db78481bba40",
    "SBE/verification/01_Performance.md": "cb545d3cc849b8d9689af545696f66c951379a1021f937f60a585c70b6ec5bfd",
    "SBE/verification/02_Desk_and_soak.md": "bf95a9aba74e3878cfa60e0a8e25e9e1ee1fd2bbe9ff4a313fa5b4e24a65d3fa",
    "SBE/delivery/Release.md": "c635b5878c698e5db8927e5522dc1213051d2d9617a58cb08f41194b4b9450ef",
}
GATES = {
    "availability": ["clean-install"],
    "correctness": ["correctness-suite", "fault-campaign", "mixed-language", "mixed-capability"],
    "benefit": ["fixed-quote"],
    "deployment": ["controlled-restart", "restore-backup", "reader-only", "old-writer-refused",
                   "reader-floor", "support-checklist", "release-notes"],
    "desk": ["browser-render"],
}
ARTIFACTS = ("baseBroker", "excludedBroker", "broker", "driver", "configuration", "layout", "lockfile")
FLOORS = ["APPLIED", "WRITTEN", "DURABLE"]
NEXT = {"r0": 750000, "v1": 400000, "v10": 250000, "j1": 300000, "j10": 225000,
        "d1": 300000, "d10": 225000, "replay": 2500000}
# J1 B and J2 A are different runtime configurations of the same binary.
ROLES = {"J0": ("base", "excluded"), "J1": ("excluded", "off"),
         "J2": ("enabled", "bound-idle"), "N0": ("native-json", "native-sbe"),
         "N1": ("legacy-json", "native-sbe"), "M1": ("native-sbe", "mixed"),
         "U1": ("json-to-browser", "sbe-to-browser")}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def count(n, minimum=0):
    require(type(n) is int and n >= minimum, f"expected integer >= {minimum}")
    return n


def table(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def matrix(package=None):
    require(hashlib.sha256(MATRIX.read_bytes()).hexdigest() == MATRIX_SHA, "matrix digest mismatch")
    rows = table(MATRIX)
    result = {r["id"]: r for r in rows}
    require(len(result) == len(rows) == 76, "expected 76 unique definitions")
    if package:
        for name, digest in SOURCES.items():
            require(hashlib.sha256((package / name).read_bytes()).hexdigest() == digest, f"source drift: {name}")
        global_rows = [r for r in table(package / "testing/Experiments.csv") if r["phase"] == "S15"]
        local_rows = [r for r in table(package / "SBE/verification/Experiments.csv") if r["phase"] == "P15"]
        for row, g, local in zip(rows, global_rows, local_rows, strict=True):
            expected = dict(g, workload=local["workload"], readers=local["readers"])
            require(row == expected and g["workload"] == row["workload"] + " | readers " + row["readers"]
                    and list(g.values()) == ["SBE-" + local["id"], "S15", local["comparison"], g["workload"],
                                             local["metric"], local["duration"], local["validation"], local["status"]],
                    f"source mismatch: {row['id']}")
    return result


def checked_file(root, ref):
    path = (root / ref["path"]).resolve()
    require(path.is_relative_to(root) and path.is_file() and path.stat().st_size > 0,
            "missing or empty local file")
    with path.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == ref["sha256"], "SHA-256 mismatch")
    return path


def unique(items):
    result = {}
    for key, value in items:
        require(key not in result, f"duplicate key {key}")
        result[key] = value
    return result


def read(path):
    return json.loads(path.read_text(), object_pairs_hook=unique)


def exact(arm, field, expected):
    counts = arm[field]
    require(isinstance(counts, list) and [count(n) for n in counts] == expected, f"wrong {field} denominator")


def check_idle(proof, metrics, codec, n, fingerprint):
    """Bind counters alone do not establish that the negotiated sessions stayed connected."""
    protocol = f"flux.{codec}.v1"
    require(count(proof["brokerPid"], 1) == count(metrics["brokerPid"], 1), "different broker")
    require(proof["protocol"] == protocol, "wrong codec")
    bindings = proof["bindings"]
    require(isinstance(bindings, list) and len(bindings) == n, "missing idle handles")
    sessions = set()
    for evidence in bindings:
        sid, handle = evidence["session"], evidence["bound"]
        require(isinstance(sid, str) and sid and sid not in sessions, "missing or repeated session")
        sessions.add(sid)
        require(evidence["principal"] == "idle" and evidence["protocol"] == protocol, "authentication or profile")
        require(handle["op"] == "BOUND" and handle["topic"] == "quotes" and handle["journaled"] is False
                and count(handle["generation"]) == 1 and handle["fingerprint"] == fingerprint
                and count(handle["topicHandle"], 1) <= 2**32-1, "wrong idle binding")
    require(proof["confirmed"] == [row["session"] for row in bindings], "idle session lost")
    for sample in ("before", "after"):
        registry, topic = proof[sample]["registry"], proof[sample]["topic"]
        require(registry["allowBinds"] is True and registry["protobuf"] is True
                and count(registry["layouts"]) == 1 and count(registry["binds"]) == n,
                "registry off or unexpected bind count")
        for key in ("bindDenied", "bindMismatch", "otherBindErrors", "invalidatedHandles",
                    "invalidBinaryFrames", "invalidBinaryRecords"):
            require(count(registry[key]) == 0, key)
        require(topic["fingerprint"] == fingerprint and count(topic["generation"]) == 1, "wrong idle layout")
        for key in ("committedOffset", "sbeInputs", "protobufInputs", "jsonInputs", "liveRows", "replayRows"):
            require(count(topic[key]) == 0, "activity on idle topic")


def digest_field(value):
    require(isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value), "invalid ledger digest")
    return value


def desk_evidence(row, users, *, paint=False):
    """Reconcile each eligible reader before computing nearest-rank freshness."""
    require(isinstance(row["trialId"], str) and row["trialId"].strip(), "missing desk trial")
    require(isinstance(row["userEvidence"], list) and len(row["userEvidence"]) == users,
            "missing desk user evidence")
    timeline = digest_field(row["timelineSha256"])
    cohort, histogram = {}, Counter()
    for item in row["userEvidence"]:
        user = item["userId"]
        require(isinstance(user, str) and user.strip() and user not in cohort, "missing or duplicate user")
        if paint:
            require(item["confirmedPaint"] is True, "paint not confirmed for user")
            cohort[user] = ()
        else:
            n = count(item["eligible"])
            expected = digest_field(item["expectedProtectedSha256"])
            window = digest_field(item["expectedWindowSha256"])
            require(count(item["delivered"]) == n and item["deliveredProtectedSha256"] == expected
                    and item["observedWindowSha256"] == window and count(item["unauthorized"]) == 0,
                    "protected delivery or window mismatch")
            cohort[user] = (n, expected, window)
        # Each bin counts one or more 250 ms display intervals, including quiet
        # intervals. Churn arms evaluate their measured steady subset separately.
        require(isinstance(item["ageUs"], list) and item["ageUs"], "empty freshness histogram")
        last, observed = -1, 0
        for age, number in item["ageUs"]:
            require(count(age) > last, "unsorted or duplicate freshness bin")
            histogram[age] += count(number, 1)
            observed += number
            last = age
        require(observed == count(item["intervals"], 1) and count(item["missing"]) == 0,
                "missing freshness samples")
        full = count(row["seconds"], 300) * 4
        if paint or row["variant"] == "steady":
            require(observed == full, "incomplete steady sampling")
        else:
            require(observed <= full, "excess churn samples")
    total = sum(histogram.values())
    rank = (total * 99 + 99) // 100
    for age, number in sorted(histogram.items()):
        rank -= number
        if rank <= 0:
            break
    require(age == count(row["renderP99Us" if paint else "modelP99Us"]) <= 500000,
            "incorrect or slow measured freshness")
    if paint:
        require(total == row["timings"], "wrong paint timing denominator")
    else:
        require(sum(values[0] for values in cohort.values()) == row["expectedProtected"],
                "user totals disagree with protected denominator")
    return timeline, tuple(sorted(cohort.items()))


def audit_arm(arm, spec):
    """Return the equal-work unit for a paired comparison."""
    if spec is None:  # E05 codec CPU target, independent of the N1 product result
        n = count(arm["operations"], 1000000)
        count(arm["cpuNs"], 1)
        require(count(arm["valid"]) == n, "invalid codec sample")
        if arm["arm"] == "B":
            require(count(arm["jsonBusinessDecodes"]) == count(arm["borrowedReadAllocations"]) == 0,
                    "hidden JSON conversion or allocating field read")
        return n
    name, comparison = spec["id"], spec["comparison"]
    case, readers = name.split("-")[-1], int(spec["readers"])
    candidate = arm["arm"] == "B"
    roles = ROLES.get(comparison)
    if comparison == "N2":
        roles = ("native-json", "json-to-sbe") if case == "JSON" else ("native-sbe", "sbe-to-json")
    role = roles[int(candidate)]
    binary = {"base": "baseBroker", "excluded": "excludedBroker"}.get(role, "broker")
    require(arm["role"] == role and arm["binary"] == binary, "wrong comparison arm or binary")
    if comparison == "J2":
        n = count(arm["idleBindings"])
        require((n > 0) == candidate, "missing negotiated idle contrast")
        require(arm["idleCodec"] in ("sbe", "protobuf"), "wrong idle profile")
        check_idle(arm["idleProof"], arm, arm["idleCodec"], n, digest_field(arm["idleFingerprint"]))
    if role == "native-sbe" or (role == "mixed" and case == "0"):
        require(count(arm["jsonBusinessDecodes"]) == 0, "native JSON materialization")
    if comparison == "U1":
        require(count(arm["users"]) == readers and count(arm["warmupSeconds"]) >= 60
                and count(arm["seconds"]) >= 300 and count(arm["authenticatedSockets"]) == readers
                and count(arm["protected"]) == 20000 * arm["seconds"]
                and count(arm["market"]) == 50000 * arm["seconds"], "desk load or duration")
        require(count(arm["expectedProtected"], 1) == count(arm["deliveredProtected"])
                and arm["windowsExact"] is True and arm["staleIndicator"] is True
                and count(arm["modelP99Us"], 1) <= 500000 and arm["boundedQueues"] is True,
                "protected delivery, window, queue or model freshness")
        return arm["seconds"], desk_evidence(arm, readers)
    if case == "replay" and not name.startswith("SBE-stress-"):
        require(count(arm["endMarkers"]) == 5, "missing replay end")
        count(arm["elapsedNs"], 1)
        exact(arm, "passes", [5000] * 5)
        exact(arm, "delivered", [25000])
        return 25000
    n = count(arm["scheduled"], 1)
    require(count(arm["acked"]) == n and count(arm["accepted"]) == n, "incomplete receipts")
    floor = {"j1": "WRITTEN", "j10": "WRITTEN", "d1": "DURABLE", "d10": "DURABLE"}.get(case)
    if floor is None and spec["workload"] in ("volatile", "volatile raw", "200k/s volatile"):
        floor = "APPLIED"
    floor = floor or arm["requested"]
    require(arm["requested"] == floor and FLOORS.index(arm["achieved"]) >= FLOORS.index(floor)
            and count(arm["floorErrors"]) == 0, "wrong receipt floor")
    if floor == "DURABLE":
        require(arm["negotiated"] == "DURABLE" and arm["recovered"] is True
                and count(arm["syncedThrough"]) >= count(arm["lastOffset"], n), "unsafe strict frontier")
    if name.startswith("SBE-stress-"):
        expected = arm["eligible"]
        require(isinstance(expected, list) and len(expected) == readers and arm["reconciled"] is True
                and count(arm["outstanding"]) == 0, "incomplete stress oracle")
        expected = [count(value) for value in expected]
        count(arm["rssPeak"], 1)
        count(arm["worstP99Ns"])
        count(arm["drainNs"])
        if case in ("tls", "keys") or (case == "filter" and arm["variant"] == "100"):
            require(expected == [n] * readers, "incomplete all-events stress oracle")
        if case == "pressure":
            require(expected.count(n) >= readers - 1 and count(arm["blockedReaders"]) == 1, "healthy reader loss")
        if case == "filter":
            require(count(arm["selectivityPercent"]) == int(arm["variant"]), "wrong filter workload")
            if arm["variant"] == "0":
                require(expected == [0] * readers, "zero selectivity")
            else:
                require(sum(expected) > 0, "empty filter oracle")
        elif case != "churn":
            require(sum(expected) > 0, "empty stress oracle")
        if case == "keys":
            require(count(arm["keys"]) == int(arm["variant"].split("-")[1]), "wrong key workload")
        exact(arm, "delivered", expected)
        # Filters, revocation and replay can legitimately change eligibility.
        # A pair must still exercise the same oracle at each reader position.
        return n, floor, tuple(expected)
    exact(arm, "delivered", [n] * readers)
    require(count(arm["seconds"]) >= 30 and count(arm["warmupSeconds"]) >= 30, "short timed arm")
    if case in ("p1", "p10") or name.startswith("SBE-scale-"):
        require(n == 200000 * arm["seconds"] and count(arm["publishers"]) == 4
                and arm["warmupRate"] == 10000 and count(arm["calibratedRate"]) >= 250000, "paced workload")
        late = arm["late400"]
        require(len(late) == readers and all(count(x) <= n // 100 for x in late)
                and max(count(arm["pooledP99Ns"], 1), count(arm["worstP99Ns"], 1)) <= 400000,
                "paced p99 or exact late count")
        require(count(arm["worstP999Ns"], 1) >= arm["worstP99Ns"], "p99.9 below p99")
    if comparison in ("M1", "N2"):
        if comparison == "M1":
            json_readers = int(case) // 10 if candidate else 0
        else:
            json_readers = 10 if role in ("native-json", "sbe-to-json") else 0
        require(count(arm["jsonReaders"]) == json_readers and arm["boundedQueues"] is True, "wrong reader mix")
        if role in ("mixed", "sbe-to-json", "json-to-sbe") and (comparison == "N2" or json_readers):
            count(arm["conversions"], 1)
        count(arm["cacheHits"])
        count(arm["cpuNs"], 1)
        count(arm["worstP99Ns"], 1)
        # Mixed-reader and bridge costs use equal traces at the same requested floor.
        return arm["seconds"], floor, n
    # Unpaced throughput pairs can legitimately achieve different counts.
    return arm["seconds"]


def variants(name):
    return {
        "SBE-stress-filter": ("0", "1", "50", "100"),
        "SBE-stress-keys": ("hot-100", "cold-10000"),
        "SBE-N1-p10": ("fixed", "wide"),
    }.get(name, ("steady", "churn") if name.startswith("SBE-desk-") else ("default",))


def audit_pairs(name, row, spec):
    # Keep A/A noise controls outside the minimum five candidate pairs.
    pairs = row["pairs"]
    require(len(pairs) == row["planned"] and row["noiseAccepted"] is True, "missing pairs or noisy control")
    count(row["seed"])
    if spec and spec["comparison"] == "J2":
        identities = {(a["idleCodec"], a["idleFingerprint"]) for p in pairs for a in p["arms"]}
        populations = {a["idleBindings"] for p in pairs for a in p["arms"] if a["arm"] == "B"}
        require(len(identities) == len(populations) == 1, "changing idle contrast")
    for variant in variants(name):
        group = [p for p in pairs if p["variant"] == variant]
        required = 1 if name.startswith("SBE-desk-") else 5
        require(len(group) > required and row["first"] in ("AB", "BA"), f"missing {variant} rounds")
        throughput, tails, costs, wire, rates = [], [], [], [], []
        for i, pair in enumerate(group):
            order = "AA" if i == 0 else (row["first"] if i % 2 else row["first"][::-1])
            arms = pair["arms"]
            require([a["arm"] for a in arms] == list(order), "expected AA then alternating AB/BA")
            units = []
            for arm in arms:
                require(arm["environment"] == row["environment"] and arm["invalid"] == []
                        and arm["fullRate"] is True and arm["variant"] == variant and arm["auditExact"] is True,
                        "unmatched, incomplete or under-driven arm")
                units.append(audit_arm(arm, spec))
            require(units[0] == units[1], "unmatched duration or work")
            if not i:
                continue
            a, b = sorted(arms, key=lambda arm: arm["arm"])
            case = name.split("-")[-1]
            if name == "fixed-quote":
                costs.append(b["cpuNs"] / a["cpuNs"])
            if spec and spec["comparison"].startswith("J") and case in NEXT:
                def speed(arm):
                    if case == "replay":
                        return 25000 * 1000000000 / arm["elapsedNs"]
                    return arm["accepted"] / arm["seconds"]
                require(min(speed(a), speed(b)) >= NEXT[case], "absolute legacy throughput miss")
                throughput.append(speed(b) / speed(a))
            if case in ("p1", "p10"):
                def tail(arm):
                    return max(arm["pooledP99Ns"], arm["worstP99Ns"])
                tails.append(tail(b) / tail(a))
                require(b["worstP999Ns"] * 100 <= a["worstP999Ns"] * 110, "p99.9 regression")
            if name == "SBE-N1-p10" and variant == "fixed":
                # Same scheduled and delivered denominators, complete WebSocket bytes.
                wire.append(count(b["wsBytes"], 1) / count(a["wsBytes"], 1))
                costs.append(count(b["combinedCpuNs"], 1) / count(a["combinedCpuNs"], 1))
                if "sustainableRate" in a or "sustainableRate" in b:
                    require(min(count(arm["stableSeconds"]) for arm in arms) >= 300, "short rate confirmation")
                    rates.append(count(b["sustainableRate"], 1) / count(a["sustainableRate"], 1))
        if throughput:
            require(min(throughput) >= .95 and median(throughput) >= .98, "legacy throughput regression")
        if tails:
            require(median(tails) <= 1.05 and (not spec["comparison"].startswith("J") or max(tails) <= 1.05),
                    "p99 regression")
        if wire:
            require(median(wire) <= .80 and (median(costs) <= .85 or
                    (len(rates) == len(costs) and median(rates) >= 1.15)), "N1 fixed quote benefit miss")
        elif costs:
            require(median(costs) <= .85, "below E05 codec CPU target")
    require(all(p["variant"] in variants(name) for p in pairs), "unexpected variant")


def validate_report(name, row, spec=None):
    total = count(row["planned"], 1)
    require(count(row["observed"]) == total, "incomplete denominator")
    require(row["status"] == "pass" and row["invalid"] == [], f"{row['status']}: {row['invalid']}")
    require(all(isinstance(row[k], str) and row[k].strip() for k in ("command", "environment")),
            "missing command or environment")
    if name == "support-checklist":
        require(isinstance(row["signedOffBy"], str) and row["signedOffBy"].strip(), "unsigned support checklist")
    elif name == "browser-render":
        require(count(row["renderedUsers"]) == 500 and row["confirmedPaint"] is True
                and count(row["timings"]) == total >= 500 and row["fullRate"] is True
                and count(row["renderP99Us"], 1) <= 500000, "partial or slow render evidence")
        desk_evidence(row, 500, paint=True)
    elif name == "SBE-soak":
        require(count(row["seconds"]) >= 86400 and count(row["minuteSamples"]) >= 1440
                and count(row["hourHistograms"]) >= 24 and isinstance(row["mix"], str) and row["mix"].strip()
                and count(row["stableRate"]) > 0
                and row["steadyPercent"] == 60 and row["peakPercent"] == 90
                and count(row["hourlyPeaks"]) >= 24 and row["peakSeconds"] == 300
                and row["injections"] == {"2": "reconnect", "6": "slow", "12": "restart", "18": "mismatch"}
                and row["ledgerRecovered"] is True and row["boundedQueues"] is True
                and row["unexplainedGrowth"] is False, "incomplete or unstable soak")
    elif name == "fixed-quote" or spec:
        audit_pairs(name, row, spec)


def groups(definitions):
    agenda = {key: list(names) for key, names in GATES.items()}
    agenda["matrix"] = []
    for name, spec in definitions.items():
        area = {"U1": "desk", "mixed": "deployment"}.get(spec["comparison"], "matrix")
        agenda[area].append(name)
    return agenda


def check(path):
    definitions = matrix()
    agenda = groups(definitions)
    root = path.resolve().parent
    packet = read(path)
    errors = {area: [] for area in [*agenda, "artifacts"]}
    pinned = {}
    if not re.fullmatch("[0-9a-f]{40}", packet.get("revision", "")) or packet.get("matrixSha256") != MATRIX_SHA:
        errors["artifacts"].append("missing candidate revision or wrong experiment plan")
    for key in ARTIFACTS:
        try:
            ref = packet["artifacts"][key]
            checked_file(root, ref)
            pinned[key] = ref["sha256"]
        except (OSError, KeyError, ValueError, TypeError) as error:
            errors["artifacts"].append(f"{key}: {error}")
    if pinned.get("broker") == pinned.get("excludedBroker"):
        errors["artifacts"].append("runtime off does not establish compile-time exclusion")
    if set(packet.get("reports", {})) - {n for ns in agenda.values() for n in ns}:
        errors["matrix"].append("unexpected reports outside the frozen plan")
    complete = []
    desk_candidates, render = {}, None
    for area, names in agenda.items():
        for name in names:
            try:
                report = read(checked_file(root, packet["reports"][name]))
                require(report["id"] == name and report["revision"] == packet["revision"]
                        and report["artifacts"] == pinned, "wrong gate, revision or artifact set")
                validate_report(name, report, definitions.get(name))
                checked_file(root, report["raw"])
                if name == "browser-render":
                    render = report
                if name == "SBE-desk-500":
                    for pair in report["pairs"]:
                        for arm in pair["arms"]:
                            if arm["arm"] == "B" and arm["variant"] == "steady":
                                require(arm["trialId"] not in desk_candidates, "reused desk trial identifier")
                                desk_candidates[arm["trialId"]] = arm
                if name in definitions:
                    complete.append(name)
            except (OSError, KeyError, ValueError, TypeError, IndexError, OverflowError) as error:
                errors[area].append(f"{name}: {error}")
    if render:
        candidate = desk_candidates.get(render["trialId"])
        if (not candidate or render["timelineSha256"] != candidate["timelineSha256"]
                or render["seconds"] != candidate["seconds"]
                or {r["userId"] for r in render["userEvidence"]} != {r["userId"] for r in candidate["userEvidence"]}):
            errors["desk"].append("browser-render: no matching steady 500-user candidate trial")
    standalone = not any(v for k, v in errors.items() if k != "desk")
    return {"matrix": {"planned": len(definitions), "complete": len(complete),
                       "pending": sorted(set(definitions) - set(complete))},
            "standaloneReadyForReview": standalone,
            "deskReadyForReview": standalone and not errors["desk"],
            "productionApproved": False, "blockers": errors}


def template():
    ref = {"path": "", "sha256": ""}
    names = [name for group in groups(matrix()).values() for name in group]
    return {"matrixSha256": MATRIX_SHA, "revision": "", "artifacts": dict.fromkeys(ARTIFACTS, ref),
            "reports": dict.fromkeys(names, ref)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("packet", type=Path, nargs="?")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--template", action="store_true")
    mode.add_argument("--verify-package", type=Path, help="compare both original tables and source digests")
    args = parser.parse_args()
    try:
        if args.template:
            print(json.dumps(template(), indent=2))
            return 0
        if args.verify_package:
            print(f"{len(matrix(args.verify_package))} matching definitions. No results evaluated.")
            return 0
        if not args.packet:
            parser.error("supply an evidence packet or --template")
        result = check(args.packet)
    except (OSError, ValueError, AttributeError, TypeError) as error:
        print(f"invalid evidence packet: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return int(not result["deskReadyForReview"])


if __name__ == "__main__":
    sys.exit(main())
