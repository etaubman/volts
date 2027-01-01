"""Opt-in desk traces. All timestamps share the driver's monotonic nanosecond clock."""

from math import ceil
import os
from pathlib import Path
import struct

PERIOD = 250_000_000


def distribution(values):
    if not values:
        return {"samples": 0}
    ordered = sorted(values)
    return dict(samples=len(values), p99Ns=ordered[ceil(len(values) * .99) - 1],
                maxNs=ordered[-1])


class Reader:
    def __init__(self, user):
        self.user = user
        self.pending = {}
        self.times = {}
        self.displayed = {}
        self.paints = []
        self.resume = self.repaired = self.drained = None

    def commit(self, rows, head, symbols, now):
        # The seed writes one version per symbol. Subsequent writes cycle
        # deterministically, so validation needs no broker-provided row image.
        n = head - symbols
        for ticker, receipt in self.pending.items():
            slot = int(ticker[1:])
            expected = max(0, n - (n - 1 - slot) % symbols)
            if rows[ticker][0] != expected:
                raise ValueError("quote differs from generator at cut")
            self.times[ticker] = receipt, now
        self.pending.clear()

    def paint(self, now, offset, head, visible, rows, latest):
        changes = []
        for ticker in visible:
            seq, sent = rows[ticker]
            original = seq and latest.get(ticker) != rows[ticker]
            changed = seq and self.displayed.get(ticker, 0) != seq
            if original or changed:
                changes.append([seq, sent, *self.times[ticker], bool(original), bool(changed)])
            self.displayed[ticker] = seq
        self.paints.append([now, offset, head, changes])

    def record(self, slow, rejoin):
        return dict(user=self.user, slow=slow, rejoin=rejoin, paints=self.paints,
                    resume=self.resume, repaired=self.repaired, drained=self.drained)


def scheduled_ages(start, end, paints, acks, symbols, extra, visible):
    """Oldest missing visible update at each tick, including skipped paints.

    Each complete cut covers all versions through head. ACK receipt is a
    conservative witness of eligibility, even if the subscriber is frozen.
    """
    cursor = offset = n = 0
    for tick in range(start + PERIOD, end + 1, PERIOD):
        while cursor < len(paints) and paints[cursor][0] <= tick:
            _, offset, head, _ = paints[cursor]
            n = head - symbols
            cursor += 1
        lo = offset + extra
        slot = n % symbols
        first = n if lo <= slot < lo + visible else n + (lo - slot) % symbols
        yield max(0, tick - acks[first]) if first < len(acks) else 0


def summarize(run, books, symbols, extra, visible):
    readers = [r for driver in run.receiver_stats for r in driver["readers"]]
    intervals, original, changed, replay, delivery, apply, wait, delay = ([] for _ in range(8))
    trace = os.environ.get("VOLTS_DESK_TRACE")
    exact = []
    if trace and Path(trace).is_file():
        raw = Path(trace).read_bytes()
        if len(raw) % 8 == 0:
            exact = [ns for ns, in struct.iter_unpack("<Q", raw)]
    timeline = exact if trace else run.quote_acks
    lanes = [timeline[i::books] for i in range(books)]
    broker = []
    lower = []
    for reader in readers:
        acks = lanes[reader["user"] % books]
        paints = reader["paints"]
        reader["agesNs"] = list(scheduled_ages(
            run.start, run.end, paints, acks, symbols, extra, visible
        ))
        previous = run.start
        gaps = []
        missed = late = 0
        for now, _, _, samples in paints:
            due = previous + PERIOD
            if now <= run.end:
                gaps.append(now - previous)
                late += now > due
                missed += max(0, (now - previous) // PERIOD - 1)
                previous = now
            for seq, sent, received, applied, legacy, fresh in samples:
                age = now - sent
                if legacy:
                    original.append(age)
                if not fresh:
                    replay.append(age)
                    continue
                changed.append(age)
                delivery.append(received - sent)
                apply.append(applied - received)
                # An early drain paint can preempt the scheduled deadline.
                deadline = min(now, max(due, applied))
                wait.append(deadline - applied)
                delay.append(now - deadline)
                index = (seq - 1) * books + reader["user"] % books
                if index < len(run.quote_acks):
                    lower.append(max(0, received - run.quote_acks[index]))
                if index < len(exact):
                    broker.append(received - exact[index])
        reader["intervals"] = distribution(gaps)
        reader["latePaints"] = late
        reader["missed"] = missed + (run.end - previous) // PERIOD
        intervals.extend(gaps)
    return dict(
        scenario=run.args.measure, start=run.start, end=run.end, periodNs=PERIOD,
        readers=readers, quoteAckNs=run.quote_acks,
        **(dict(quoteCommitNs=exact, commitToReceipt=distribution(broker)) if trace else {}),
        paintFields=["paintNs", "offset", "head", "changes"],
        changeFields=["seq", "sentNs", "receivedNs", "appliedNs", "legacy", "fresh"],
        intervals=distribution(intervals), missed=sum(r["missed"] for r in readers),
        latePaints=sum(r["latePaints"] for r in readers),
        original=distribution(original), changed=distribution(changed), replay=distribution(replay),
        publishToReceipt=distribution(delivery), commitToReceiptLower=distribution(lower),
        receiptToApply=distribution(apply), applyToTick=distribution(wait), late=distribution(delay),
    )
