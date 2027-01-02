"""Independent Q03 scoring for monotonic millisecond traces."""
from bisect import bisect_right
from hashlib import sha256
import json
from math import ceil


def scheduled_samples(end_ms, eligible, displays, callbacks):
    """Score the last visible version at each due time, even between callbacks.

    eligible contains ordered source times, one per version starting at zero.
    displays contains (paint time, version, receive time). All clocks share an
    origin. A later paint cannot repair an earlier missing display.
    """
    if not eligible or eligible[0] != 0 or not displays or displays[0][0] != 0:
        raise ValueError("missing initial cut")
    if list(eligible) != sorted(eligible) or list(callbacks) != sorted(callbacks):
        raise ValueError("unordered trace")
    paints = [paint for paint, _, _ in displays]
    if paints != sorted(paints):
        raise ValueError("unordered paints")
    last = -1
    for paint, version, receive in displays:
        if not last <= version < len(eligible) or version < 0:
            raise ValueError("invalid displayed version")
        if not eligible[version] <= receive <= paint:
            raise ValueError("impossible receive time")
        last = version

    for due in range(250, end_ms + 1, 250):
        current = bisect_right(eligible, due) - 1
        _, shown, receive = displays[bisect_right(paints, due) - 1]
        i = bisect_right(callbacks, due - 1)
        drift = callbacks[i] - due if i < len(callbacks) else None
        yield dict(due=due, versions=current - shown,
                   lag=eligible[current] - eligible[shown],
                   network=receive - eligible[shown], drift=drift,
                   missed=drift is None or drift >= 250)


def freshness(readers):
    def p99(values):
        return sorted(values)[ceil(len(values) * 0.99) - 1]

    lags = {user: [s["lag"] for s in trace] for user, trace in readers.items()}
    if not lags or not all(lags.values()) or len(set(map(len, lags.values()))) != 1:
        raise ValueError("incomplete reader samples")
    return dict(pooled=p99([lag for values in lags.values() for lag in values]),
                stale={user for user, values in lags.items() if p99(values) > 500})


def reconcile(expected, received):
    """Each user's ordered (sequence, payload) pairs come from a separate ledger."""
    def digest(rows):
        return sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).digest()

    return {
        user: dict(sequence=[s for s, _ in expected.get(user, [])] ==
                            [s for s, _ in received.get(user, [])],
                   digest=digest(expected.get(user)) == digest(received.get(user)))
        for user in expected.keys() | received.keys()
    }


def topology(views, target):
    """Count only authenticated connections with confirmed initial snapshots."""
    sockets = {address for _, address, _ in views}
    users = {user for user, _, _ in views}
    if len(set(views)) != len(views):
        raise ValueError("duplicate view")
    return dict(views=len(views), sockets=len(sockets), users=len(users),
                independent=len(views) == len(sockets) == len(users) == target)
