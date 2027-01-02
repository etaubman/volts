"""Build a disposable Linux desk probe from a committed tree, outside the checkout."""

import argparse
from pathlib import Path
import subprocess
import sys


def build(directory, revision):
    if sys.platform != "linux":
        raise SystemExit("The desk commit probe requires Linux CLOCK_MONOTONIC")
    directory.mkdir(parents=True)
    sha = subprocess.check_output(["git", "rev-parse", "--verify", revision + "^{commit}"],
                                  text=True).strip()
    with subprocess.Popen(["git", "archive", sha], stdout=subprocess.PIPE) as archive:
        subprocess.run(["tar", "-xf", "-", "-C", directory], stdin=archive.stdout, check=True)
        if archive.wait():
            raise SystemExit("git archive failed")
    engine = directory / "crates/volts-broker/src/engine.rs"
    source = engine.read_text()
    marker = "self.commit_times.record(committed_at, offset, window_start);"
    if source.count(marker) != 1:
        raise SystemExit("Review the engine commit point before rebuilding the probe")
    probe = (directory / "scripts/desk_probe.rs").read_text()
    engine.write_text(source.replace(marker, marker + "\n" + probe))
    subprocess.run(["cargo", "build", "--release", "--locked", "-p", "volts-broker",
                    "--bin", "volts-broker", "--target-dir", directory / "target"],
                   cwd=directory, check=True)
    (directory / "revision").write_text(sha)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--revision", default="HEAD")
    args = parser.parse_args()
    build(args.directory.resolve(), args.revision)
