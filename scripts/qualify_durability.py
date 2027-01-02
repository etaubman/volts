"""Run local durability checks with isolated test data and loopback brokers."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run(*args):
    print("+", *args, flush=True)
    subprocess.run(args, cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tier", choices=["pr", "nightly"])
    tier = parser.parse_args().tier
    nightly = tier == "nightly"
    storage = ["cargo", "test", "--locked", "-p", "volts-storage"]
    run(*storage, "--lib", "qualification::", "--",
        *(["--include-ignored"] if nightly else []))
    if nightly:
        run(*storage, "--", "--test-threads=1")
    else:
        run(*storage, "--test", "wal_fault_injection", "--test", "native_journal",
            "--test", "native_rotation")
    run("cargo", "test", "--locked", "-p", "volts-broker",
        *(["--test", "checkpoint_crash_consistency"] if nightly else []),
        "--test", "bookmark_failover_multiprocess",
        "--test", "ha_failover_multiprocess", "--test", "replication_multiprocess",
        "--test", "reseed_promotion_refused", "--", "--test-threads=1")
    if not nightly:
        return

    # Finish all builds before starting a broker. Windows locks live binaries.
    run("cargo", "build", "--locked", "-p", "volts-codec", "--bin", "volts-layout")
    run("cargo", "build", "--locked", "-p", "volts-broker",
        "--features", "native-codecs", "--bin", "volts-broker")
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=ROOT))
    bins = Path(metadata["target_directory"]) / "debug"
    # Keep active journals away from checkout sync tools. Use TMPDIR or
    # TEMP to select the local filesystem being rehearsed.
    out = Path(tempfile.mkdtemp(prefix="volts-w0-"))
    print("Native evidence", out, flush=True)
    run(sys.executable, "-B", "scripts/native_recovery.py",
        "--bin-dir", bins, "--out", out / "recovery")
    for codec in ["sbe", "protobuf"]:
        run(sys.executable, "-B", "scripts/native_fault_matrix.py",
            "--bin-dir", bins, "--out", out / codec, "--primary", codec)


if __name__ == "__main__":
    main()
