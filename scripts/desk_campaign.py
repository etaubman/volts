"""Run the desktop display investigation or a small CI instrumentation check."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--ci", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    binary = args.binary.resolve(strict=True)
    manifest = dict(binarySha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    host=platform.node(), platform=platform.platform(), python=sys.version,
                    revision=subprocess.getoutput("git rev-parse HEAD"),
                    status=subprocess.getoutput("git status --short"),
                    cpus=sorted(os.sched_getaffinity(0)), runs=[])
    files = []

    def run(seconds, arm, scenario):
        wrapper = out / arm
        prefix = [] if args.ci else ["taskset", "-c", "0-7"]
        command = prefix + [str(binary)] + (["--dx-commit-wake"] if arm == "wake" else [])
        wrapper.write_text('#!/bin/sh\nexec ' + shlex.join(command) + ' "$@"\n')
        wrapper.chmod(0o700)
        driver = [] if args.ci else ["taskset", "-c", "8-15"]
        driver += [sys.executable, "-B", "scripts/dx_desk_load.py", "--binary", str(wrapper),
                   "--users", "50" if args.ci else "100", "--drivers", "5",
                   "--seconds", str(seconds), "--protected", "200", "--market", "500",
                   "--seed", "5031", "--max-mib", "3072"]
        if scenario:
            driver += ["--measure", scenario]
        path = out / f"{len(files):02}-{seconds}s-{arm}-{scenario or 'off'}.json"
        files.append(str(path))
        print(path, flush=True)
        with path.open("w") as stream:
            result = subprocess.run(driver, stdout=stream)
        manifest["runs"].append(dict(command=shlex.join(driver), broker=shlex.join(command),
                                     file=str(path), exit=result.returncode))
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2))

    if args.ci:
        run(5, "control", "D1")
    else:
        for seconds in (5, 30):
            for arm in ("control", "control", "control", "wake", "wake", "control"):
                run(seconds, arm, "D3")
        for scenario in (None, "D3", "D3", None, "D1", "D2", "D4"):
            run(5, "control", scenario)
    scores = out / "scores.json"
    subprocess.run(["node", "scripts/paired-bench.mjs", "--rescore", "--out-json",
                    str(scores), *files], check=True)
    if args.ci:
        rows = json.loads(scores.read_text())["results"][0]["rows"]
        for gate in ("changed-row-display-p99", "all-user-stricter-pooled-p99",
                     "healthy-reader-steady-age", "repair-p99", "drain"):
            if not any(r["thresholdId"] == gate and r["verdict"] in ("PASS", "FAIL")
                       for r in rows):
                raise SystemExit(f"Missing valid live measurement for {gate}")


if __name__ == "__main__":
    main()
