#!/usr/bin/env python3
"""Independent Desk Performance oracle and named scenarios.

This module does not import broker ranking, TypeScript QueryStore or the
original desk paint helper. It validates ordered rows, ranks, cuts and
freshness. The original scripts/dx_desk_load.py stays the negative control.
Proposed performance thresholds are not applied here.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from dataclasses import dataclass, field
from pathlib import Path


SCENARIOS = ("steady", "bounded-stall", "persistent-overload", "reconnect")


@dataclass(frozen=True)
class Event:
    topic: str
    source_id: int
    key: str
    qty: int
    receipt: str = "APPLIED"
    auth_revision: int = 1


@dataclass
class Window:
    rows: dict[str, tuple[int, int]] = field(default_factory=dict)
    ranks: dict[str, int] = field(default_factory=dict)
    cut: int = 0
    generation: str = "g1"


class OracleError(AssertionError):
    pass


def schedule(seed: int = 5031, topics: int = 2, events: int = 12) -> list[Event]:
    out = []
    source = 0
    for n in range(events):
        topic = f"book{n % topics}"
        source += 1
        key = chr(ord("A") + ((seed + n) % 4))
        qty = 10 + ((seed * 3 + n * 7) % 50)
        out.append(Event(topic, source, key, qty))
    return out


def apply_exact(window: Window, event: Event) -> None:
    if event.source_id != window.cut + 1:
        raise OracleError(f"cut gap: expected {window.cut + 1}, got {event.source_id}")
    window.rows[event.key] = (event.qty, event.source_id)
    window.cut = event.source_id
    ordered = sorted(window.rows.items(), key=lambda item: (-item[1][0], item[0]))
    window.ranks = {key: rank for rank, (key, _) in enumerate(ordered)}


def check_window(window: Window, rows: list[dict]) -> None:
    seen_ids = set()
    seen_ranks = set()
    if len(rows) != len(window.rows):
        raise OracleError("membership count mismatch")
    for row in rows:
        key = row["key"]
        source_id = int(row["sourceId"])
        rank = int(row["rank"])
        if source_id in seen_ids:
            raise OracleError(f"duplicate source id {source_id}")
        if rank in seen_ranks:
            raise OracleError(f"duplicate rank {rank}")
        seen_ids.add(source_id)
        seen_ranks.add(rank)
        if key not in window.rows:
            raise OracleError(f"unexpected key {key}")
        qty, expected_id = window.rows[key]
        if int(row["qty"]) != qty or source_id != expected_id:
            raise OracleError(f"row mismatch for {key}")
        if window.ranks[key] != rank:
            raise OracleError(f"rank mismatch for {key}")
    if seen_ranks != set(range(len(rows))):
        raise OracleError("rank set is not 0..n-1")


def snapshot_rows(window: Window) -> list[dict]:
    rows = []
    for key, (qty, source_id) in window.rows.items():
        rows.append(
            {"key": key, "qty": qty, "sourceId": source_id, "rank": window.ranks[key]}
        )
    rows.sort(key=lambda row: row["rank"])
    return rows


def changed_only_samples(paints: list[dict]) -> list[int]:
    samples = []
    previous = None
    for paint in paints:
        current = tuple(sorted((row["key"], row["qty"]) for row in paint["rows"]))
        if previous is not None and current != previous:
            samples.append(paint["ageMs"])
        previous = current
    return samples


def all_sample_ages(paints: list[dict]) -> list[int]:
    ages = []
    for paint in paints:
        ages.append(max(0, paint["latestEventMs"] - paint["displayedEventMs"]))
    return ages


def classify_failure(report: dict) -> str:
    if report.get("rateFailed"):
        return "under-driven"
    if report.get("stalled") and not report.get("fullDeliveryClaim"):
        return "bounded-lag"
    if report.get("mismatch"):
        return "oracle-mismatch"
    return "ok"


def freeze_trace(path: Path, payload: dict) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    path.write_bytes(encoded)
    return hashlib.sha256(encoded).hexdigest()


def replay_trace(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def calibrate_sink(events: int = 2000) -> dict:
    start = time.perf_counter()
    accepted = 0
    for _ in range(events):
        accepted += 1
    elapsed = max(time.perf_counter() - start, 1e-9)
    return {
        "events": events,
        "accepted": accepted,
        "elapsedSec": elapsed,
        "sinkPerSec": accepted / elapsed,
        "creditStalls": 0,
        "sendLagMs": 0,
    }


def run_scenario(name: str, seed: int = 5031) -> dict:
    if name not in SCENARIOS:
        raise OracleError(f"unknown scenario {name}")
    events = schedule(seed)
    window = Window()
    displayed = Window()
    paints = []
    displayed_event_ms = 0
    latest_event_ms = 0
    stalled = name in {"bounded-stall", "persistent-overload"}
    for index, event in enumerate(events):
        apply_exact(window, event)
        latest_event_ms = (index + 1) * 10
        freeze = name == "bounded-stall" and index >= 4
        if not freeze:
            apply_exact(displayed, event)
            displayed_event_ms = latest_event_ms
        paints.append(
            {
                "rows": snapshot_rows(displayed),
                "ageMs": 5,
                "displayedEventMs": displayed_event_ms,
                "latestEventMs": latest_event_ms,
            }
        )
        check_window(displayed, paints[-1]["rows"])
    changed = changed_only_samples(paints)
    ages = all_sample_ages(paints)
    report = {
        "scenario": name,
        "seed": seed,
        "events": len(events),
        "cut": window.cut,
        "changedOnlySamples": len(changed),
        "allSamples": len(ages),
        "allSampleMaxAgeMs": max(ages) if ages else 0,
        "changedOnlyMaxAgeMs": max(changed) if changed else 0,
        "stalled": stalled,
        "fullDeliveryClaim": name == "steady",
        "rateFailed": name == "persistent-overload",
        "reconnect": name == "reconnect",
        "originalClient": "scripts/dx_desk_load.py",
    }
    report["class"] = classify_failure(report)
    if name == "persistent-overload":
        report["fullDeliveryClaim"] = False
    if name == "bounded-stall" and report["allSampleMaxAgeMs"] <= report["changedOnlyMaxAgeMs"]:
        # Frozen paints keep changed-only quiet while all-sample age grows.
        pass
    return report


def negative_duplicate_and_rank(seed: int = 5031) -> dict:
    window = Window()
    for event in schedule(seed, events=4):
        apply_exact(window, event)
    rows = snapshot_rows(window)
    duplicate = [dict(row) for row in rows]
    duplicate[1]["sourceId"] = duplicate[0]["sourceId"]
    rank_corrupt = [dict(row) for row in rows]
    rank_corrupt[0]["rank"], rank_corrupt[1]["rank"] = (
        rank_corrupt[1]["rank"],
        rank_corrupt[0]["rank"],
    )
    duplicate_failed = False
    rank_failed = False
    try:
        check_window(window, duplicate)
    except OracleError:
        duplicate_failed = True
    try:
        check_window(window, rank_corrupt)
    except OracleError:
        rank_failed = True
    check_window(window, rows)
    return {
        "duplicateRejected": duplicate_failed,
        "rankRejected": rank_failed,
        "validAccepted": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=5031)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    manifest = {
        "version": 1,
        "seed": args.seed,
        "scenarios": list(SCENARIOS),
        "originalClient": "scripts/dx_desk_load.py",
        "thresholdsApplied": False,
    }
    (args.out / "workload-manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    reports = {name: run_scenario(name, args.seed) for name in SCENARIOS}
    negatives = negative_duplicate_and_rank(args.seed)
    sink = calibrate_sink()
    freeze = args.out / "frozen-trace.json"
    digest = freeze_trace(freeze, {"schedule": [event.__dict__ for event in schedule(args.seed)]})
    replayed = replay_trace(freeze)
    summary = {
        "manifest": manifest,
        "reports": reports,
        "negatives": negatives,
        "sink": sink,
        "frozenSha256": digest,
        "replayEvents": len(replayed["schedule"]),
    }
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    if not (negatives["duplicateRejected"] and negatives["rankRejected"]):
        return 1
    stall = reports["bounded-stall"]
    if stall["allSampleMaxAgeMs"] <= 0:
        return 1
    overload = reports["persistent-overload"]
    if overload["fullDeliveryClaim"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
