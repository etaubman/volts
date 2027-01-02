"""Q03-11. Only a complete dedicated-host series can qualify the Desk workload."""

import argparse
import asyncio
from bisect import bisect_right
from hashlib import sha256
import json
from math import ceil
from pathlib import Path

from dx_desk_load import (
    BOOKS, SYMBOLS, EXTRA, VISIBLE, Done, VoltsTestBroker, Workload, errors,
)

SECOND = 10**9
TICK = SECOND // 4


class Audit:
    def __init__(self, user):
        self.user = user
        self.address = None
        self.images = []
        self.digest = sha256()

    def record(self, now, app):
        if app is None:
            self.images.append((now, None, ()))
        else:
            keys = app.run.visible[app.offset]
            self.images.append((now, app.offset + EXTRA, tuple(app.rows[k][0] for k in keys)))

    def fill(self, data):
        record = (data["desk"], data["seq"], data["symbol"], data["state"])
        self.digest.update(("%d,%d,%d,%s\n" % record).encode())

    def finish(self, app):
        return dict(user=self.user, address=self.address, images=self.images,
                    seen=app.seen, digest=self.digest.hexdigest())


def expected_fills(book, count):
    h = sha256()
    for n in range(1, count + 1):
        state = ("WORKING", "CANCELLED", "FILLED")[(n - 1) % 3]
        h.update(f"{book},{n},{(n - 1) % SYMBOLS},{state}\n".encode())
    return h.hexdigest()


def ticks(images, quotes, book, start, seconds):
    """Select the last completed paint at each due time, including stale periods."""
    times = [image[0] for image in images]
    for due in range(start + TICK, start + seconds * SECOND + 1, TICK):
        pos = bisect_right(times, due) - 1
        if pos < 0 or images[pos][1] is None:
            yield None
            continue
        _, first, versions = images[pos]
        if len(versions) != VISIBLE:
            raise ValueError("partial visible image")
        latest = (bisect_right(quotes, due) + BOOKS - 1 - book) // BOOKS
        worst = 0
        for slot, shown in enumerate(versions, first):
            eligible = max(0, latest - (latest - 1 - slot) % SYMBOLS)
            if shown > eligible or (shown and (shown - 1) % SYMBOLS != slot):
                raise ValueError("future or wrong-symbol image")
            if shown < eligible:
                old = quotes[(shown - 1) * BOOKS + book] if shown else start
                worst = max(worst, quotes[(eligible - 1) * BOOKS + book] - old)
        yield worst


def score(load):
    args = load.args
    end = load.start + args.seconds * SECOND
    deadline = end + 30 * SECOND
    gates = {}
    for lane, rate in (("fills", args.protected), ("quotes", args.market)):
        total = args.seconds * rate
        gates[lane + "Receipts"] = (
            load.stats[lane + "Sent"] == load.stats[lane + "Ack"] == total
        )
        gates[lane + "Rate"] = (
            lane in load.sent and (load.sent[lane] - load.start) * 95 <= args.seconds * SECOND * 100
        )
    parts = load.receiver_stats
    gates["drained"] = (
        len(load.completed) == 2 and max(load.completed.values()) <= deadline
        and len(parts) == args.drivers
        and all(p.get("drained") and p["drained"] <= deadline for p in parts)
    )
    gates["rss"] = 0 < load.peak_rss <= args.max_mib * 1024
    users = [u for part in parts for u in part["users"]]
    gates["sessions"] = (
        load.stats["initialized"] == len(users) == args.users
        and {u["user"] for u in users} == set(range(args.users))
        and len({u["address"] for u in users if u["address"]}) == args.users
    )
    expected = {}
    rows = []
    for u in users:
        book = u["user"] % BOOKS
        count = (args.seconds * args.protected + BOOKS - 1 - book) // BOOKS
        if book not in expected:
            expected[book] = expected_fills(book, count)
        samples = list(ticks(u.pop("images"), load.quote_times, book, load.start, args.seconds))
        # An unavailable image ranks worse than every finite lag.
        ordered = sorted(float("inf") if s is None else s for s in samples)
        p99 = ordered[ceil(0.99 * len(ordered)) - 1]
        rows.append(dict(**u, book=book, expected=count, ticksNs=samples,
                         fills=u["seen"] == count and u["digest"] == expected[book],
                         fresh=p99 <= SECOND // 2))
    gates["fanout"] = gates["sessions"] and all(r["fills"] for r in rows)
    gates["scheduledFreshness"] = (
        gates["sessions"] and len(load.quote_times) == args.market * args.seconds
        and all(r["fresh"] for r in rows)
    )
    return dict(gates=gates, readers=rows, scheduledEndNs=end, sentNs=load.sent,
                completedNs=load.completed, drainedNs=[p.get("drained") for p in parts])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--smoke", action="store_true")
    cli = parser.parse_args()
    args = argparse.Namespace(
        users=50 if cli.smoke else 500, drivers=2 if cli.smoke else 10,
        protected=400 if cli.smoke else 20000, market=1000 if cli.smoke else 50000,
        seconds=2 if cli.smoke else 30, max_mib=3072, seed=5031, audit=Audit,
    )
    load = Workload(args, cli.binary.resolve(strict=True))
    load.matched = 0
    try:
        with VoltsTestBroker(load.binary, principals=load.principals, timeout=30) as broker:
            load.broker, load.url = broker, broker.endpoint
            try:
                asyncio.run(load.run())
            except* Done:
                pass
            except* Exception as exc:
                load.failures.extend(errors(exc))
    except Exception as exc:
        load.failures.append(repr(exc))
    report = load.output()
    report.update(case="Q03-11", tier="smoke" if cli.smoke else "release")
    try:
        report.update(score(load))
        report["failures"].extend(k for k, passed in report["gates"].items() if not passed)
    except Exception as exc:
        report["failures"].append(repr(exc))
    report["result"] = "failed" if report["failures"] else ("smoke" if cli.smoke else "passed")
    print(json.dumps(report, default=str))
    return int(bool(report["failures"]))


if __name__ == "__main__":
    raise SystemExit(main())
