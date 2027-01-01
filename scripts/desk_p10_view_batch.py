#!/usr/bin/env python3
"""Independent P10 QUERY_DIFF_BATCH fixture consumer.

This peer does not import the TypeScript reducer or broker ranking. It stages
chunks privately and publishes a window only after the last part validates.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

MAX_PARTS = 16
MAX_CHANGED_KEYS = 256
REASONS = {"DELETE", "FILTER_EXIT", "WINDOW_EXIT"}


class BatchError(ValueError):
    pass


def view_batch_negotiated(welcome: dict) -> bool:
    extensions = welcome.get("extensions") or {}
    entry = extensions.get("dx_view_batch_v1") or {}
    return entry.get("version") == 1


def _u64(value) -> int:
    if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
        raise BatchError("Invalid uint64")
    if value != "0" and value.startswith("0"):
        raise BatchError("Invalid uint64")
    number = int(value)
    if number >= 2**64:
        raise BatchError("Invalid uint64")
    return number


def _cut(raw, topic: str) -> dict:
    if not isinstance(raw, dict):
        raise BatchError("Wrong cut")
    if raw.get("topic") != topic or raw.get("partition") != "0" or not raw.get("generation"):
        raise BatchError("Wrong cut")
    return {
        "topic": topic,
        "partition": "0",
        "generation": raw["generation"],
        "offset": str(_u64(raw.get("offset"))),
    }


class ViewBatchReducer:
    def __init__(self, base: dict, negotiated: bool) -> None:
        self.negotiated = negotiated
        self.sid = base["sid"]
        self.epoch = base["epoch"]
        self.topic = base["cut"]["topic"]
        self.cut = dict(base["cut"])
        self.dseq = _u64(base["dseq"])
        self.revision = base["queryRevision"]
        self.rows = [
            {"key": row["key"], "version": row["version"], "data": dict(row["data"]), "rank": rank}
            for rank, row in enumerate(base["rows"])
        ]
        self.checkpoint = self.cut["offset"]
        self.state = "live"
        self.staging = None

    def visible_keys(self) -> list[str]:
        return [row["key"] for row in self.rows]

    def apply(self, frame: dict) -> str:
        if self.state == "stale":
            return "invalidate"
        if frame.get("sid") not in (None, self.sid):
            return "staged"
        try:
            if frame.get("op") != "QUERY_DIFF_BATCH":
                raise BatchError("Unexpected delivery")
            if not self.negotiated:
                raise BatchError("Unnegotiated batch")
            return self._consume(frame)
        except (BatchError, KeyError, TypeError, ValueError):
            self._invalidate()
            return "invalidate"

    def timeout(self) -> str:
        if self.staging is not None:
            self._invalidate()
            return "invalidate"
        return "staged"

    def disconnect(self) -> None:
        self.staging = None
        self._invalidate()

    def _consume(self, frame: dict) -> str:
        dseq = _u64(frame.get("dseq"))
        if dseq != self.dseq + 1:
            raise BatchError("Delivery gap")
        if frame.get("epoch") != self.epoch:
            raise BatchError("Unknown epoch")
        if frame.get("queryRevision") != self.revision:
            raise BatchError("Unexpected revision")
        if frame.get("fromRevision") != self.revision or frame.get("toRevision") != self.revision:
            raise BatchError("Revision change uses legacy edit framing")
        if str(_u64(frame.get("baseOffset"))) != self.cut["offset"]:
            raise BatchError("Base offset mismatch")
        cut = _cut(frame.get("cut"), self.topic)
        if cut["generation"] != self.cut["generation"] or int(cut["offset"]) < int(self.cut["offset"]):
            raise BatchError("Mixed generation or cut")
        source_cut = frame.get("sourceCut")
        if not isinstance(source_cut, list) or not source_cut:
            raise BatchError("Invalid source cut")
        source = _cut(source_cut[0], self.topic)
        if source["generation"] != cut["generation"] or source["offset"] != cut["offset"]:
            raise BatchError("Source cut mismatch")
        group = frame.get("group")
        if not isinstance(group, str) or not group:
            raise BatchError("Malformed group")
        part = frame.get("part")
        parts = frame.get("parts")
        count = frame.get("count")
        if not isinstance(part, int) or not isinstance(parts, int) or not isinstance(count, int):
            raise BatchError("Malformed chunk order")
        if parts < 1 or parts > MAX_PARTS or part < 0 or part >= parts:
            raise BatchError("Malformed chunk order")
        identity = json.dumps(
            {
                "sid": self.sid,
                "epoch": self.epoch,
                "queryRevision": self.revision,
                "fromRevision": frame.get("fromRevision"),
                "toRevision": frame.get("toRevision"),
                "baseOffset": frame.get("baseOffset"),
                "cut": cut,
                "sourceCut": source_cut,
                "group": group,
                "parts": parts,
                "count": count,
            },
            sort_keys=True,
        )
        if self.staging is None:
            if part != 0:
                raise BatchError("Malformed chunk order")
            if group != str(dseq):
                raise BatchError("Group is not the first dseq")
            self.staging = {
                "group": group,
                "parts": parts,
                "next": 0,
                "count": count,
                "identity": identity,
                "rows": {row["key"]: deepcopy(row) for row in self.rows},
                "touched": set(),
                "changed": 0,
                "cut": cut,
            }
        elif (
            self.staging["group"] != group
            or self.staging["parts"] != parts
            or self.staging["count"] != count
            or self.staging["identity"] != identity
            or part != self.staging["next"]
        ):
            raise BatchError("Conflicting group metadata")

        staging = self.staging

        def touch(key: str) -> None:
            if key in staging["touched"]:
                raise BatchError("Duplicate touched key")
            staging["touched"].add(key)
            staging["changed"] += 1
            if staging["changed"] > MAX_CHANGED_KEYS:
                raise BatchError("Changed-key cap")

        removes, upserts, moves = frame.get("removes"), frame.get("upserts"), frame.get("moves")
        if not isinstance(removes, list) or not isinstance(upserts, list) or not isinstance(moves, list):
            raise BatchError("Malformed batch arrays")
        for item in removes:
            key = item["key"]
            touch(key)
            if item.get("reason") not in REASONS:
                raise BatchError("Unknown removal reason")
            _u64(item.get("version"))
            if staging["rows"].pop(key, None) is None:
                raise BatchError("Missing removal")
        for item in upserts:
            key = item["key"]
            touch(key)
            version = _u64(item.get("version"))
            if version > int(cut["offset"]):
                raise BatchError("Row newer than cut")
            rank = item.get("rank")
            if not isinstance(rank, int) or rank < 0:
                raise BatchError("Invalid integer")
            staging["rows"][key] = {
                "key": key,
                "version": str(version),
                "data": dict(item["data"]),
                "rank": rank,
            }
        for item in moves:
            if not isinstance(item, list) or len(item) != 2:
                raise BatchError("Malformed rank move")
            key = item[0]
            touch(key)
            entry = staging["rows"].get(key)
            if entry is None:
                raise BatchError("Missing ranked key")
            rank = item[1]
            if not isinstance(rank, int) or rank < 0:
                raise BatchError("Invalid integer")
            entry["rank"] = rank

        staging["next"] += 1
        self.dseq = dseq
        if staging["next"] < staging["parts"]:
            return "staged"

        if len(staging["rows"]) != staging["count"]:
            raise BatchError("Conflicting counts")
        ordered = sorted(staging["rows"].values(), key=lambda row: row["rank"])
        for index, row in enumerate(ordered):
            if row["rank"] != index:
                raise BatchError("Invalid row rank")
        self.rows = ordered
        self.cut = cut
        self.checkpoint = cut["offset"]
        self.staging = None
        return "commit"

    def _invalidate(self) -> None:
        self.state = "stale"
        self.staging = None


def replay_case(base: dict, frames: list[dict], negotiated: bool, timeout: bool = False) -> dict:
    reducer = ViewBatchReducer(base, negotiated)
    last = "staged"
    for frame in frames:
        last = reducer.apply(frame)
        if last == "invalidate":
            break
    if timeout:
        last = reducer.timeout()
    if last == "commit" and reducer.state == "live":
        return {"outcome": "commit", "keys": reducer.visible_keys(), "checkpoint": reducer.checkpoint}
    return {"outcome": "invalidate", "keys": reducer.visible_keys(), "checkpoint": reducer.checkpoint}


def load_fixtures(path: Path | None = None) -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((path or root / "fixtures/dx/view-batch.json").read_text(encoding="utf-8"))
