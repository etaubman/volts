"""Aggregate Cargo's stable pretty output, including integration and doc tests."""
import argparse
import collections
import json
import pathlib
import re
import subprocess
import sys

COMMAND = ["cargo", "test", "--workspace", "--locked", "--no-fail-fast",
           "--color", "never", "--", "--format", "pretty"]
HEADER = re.compile(r"\s*(Running .+|Doc-tests .+)")
RESULT = re.compile(r"test (.+) \.\.\. (ok|FAILED|ignored(?:, .*)?)")
SUMMARY = re.compile(r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored;")


def parse(lines):
    suite = None
    seen = {}
    problems = []
    verdicts = {}
    summary = None

    def finish():
        if not suite:
            return
        if summary is None:
            problems.append(f"incomplete suite {suite}")
        else:
            counts = collections.Counter(verdicts.values())
            if summary != (counts["ok"], counts["FAILED"], counts["ignored"]):
                problems.append(f"inconsistent test counts for {suite}")
        seen.update(verdicts)

    for line in lines:
        line = line.rstrip()
        if match := HEADER.fullmatch(line):
            finish()
            suite = match[1]
            verdicts.clear()
            summary = None
        elif suite and (match := RESULT.fullmatch(line)):
            # Some tests spawn a filtered copy of their own test binary.
            # The outer verdict follows the child's output and is authoritative.
            name, status = match.groups()
            verdicts[f"{suite} / {name}"] = status.split(",")[0]
            summary = None
        elif suite and (match := SUMMARY.match(line)):
            summary = tuple(map(int, match.groups()))
    finish()
    if not seen:
        problems.append("no test verdicts")
    return seen, problems


def aggregate(rounds):
    rows = []
    for key in sorted(set().union(*rounds)):
        failed = [i for i, r in enumerate(rounds, 1) if r.get(key) == "FAILED"]
        runs = sum(r.get(key) in ("ok", "FAILED") for r in rounds)
        rows.append(dict(test=key, runs=runs, failures=failed,
                         rate=len(failed) / runs if runs else None,
                         flag=100 * len(failed) > runs))
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("rounds", type=int)
    parser.add_argument("out", type=pathlib.Path)
    args = parser.parse_args()
    if args.rounds < 2:
        parser.error("at least two rounds required")
    args.out.mkdir()
    rounds, errors = [], []
    for i in range(1, args.rounds + 1):
        path = args.out / f"round-{i}.log"
        with path.open("wb") as log:
            result = subprocess.run(COMMAND, stdout=log, stderr=subprocess.STDOUT)
        with path.open(encoding="utf8", errors="replace") as log:
            seen, problems = parse(log)
        if result.returncode and "FAILED" not in seen.values():
            problems.append(f"unattributed cargo failure {result.returncode}")
        if rounds and seen.keys() != rounds[0].keys():
            problems.append("test inventory differs from round 1")
        errors.extend(f"round {i}: {p}" for p in problems)
        rounds.append(seen)
        print(f"round {i}: {len(seen)} verdicts, exit {result.returncode}", flush=True)
    rows = aggregate(rounds)
    report = dict(command=COMMAND, rounds=len(rounds), errors=errors, tests=rows)
    (args.out / "rates.json").write_text(json.dumps(report, indent=2), encoding="utf8")
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors) or any(row["flag"] for row in rows))


if __name__ == "__main__":
    sys.exit(main())
