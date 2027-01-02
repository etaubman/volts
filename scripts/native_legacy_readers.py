"""P11-A03 on disposable copies of every checked-in legacy storage fixture."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def sha(data):
    return hashlib.sha256(data).hexdigest()


def compare(old, new, work):
    source = Path("fixtures/storage")
    header = source / "golden-segment-header.bin"
    entry = source / "golden-entry.bin"
    assert set(source.glob("*.bin")) == {header, entry}
    for file in (header, entry, old, new):
        print(file, sha(file.read_bytes()))
    for name, data, expected in [("header", header.read_bytes(), 0),
                                 ("header_and_record", header.read_bytes() + entry.read_bytes(), 1)]:
        reports = []
        for arm, cli in (("archived", old), ("candidate", new)):
            folder = work / name / arm
            folder.mkdir(parents=True)
            segment = folder / "segment-00000000.log"
            segment.write_bytes(data)
            report = json.loads(subprocess.check_output([cli, "digest", folder, "g1"]))
            print(name, arm, report)
            assert segment.read_bytes() == data, "reader rewrote the segment"
            assert report["offset"] == expected
            reports.append(report)
        assert reports[0] == reports[1]
    print("P11-A03 legacy storage fixture comparison PASS")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Do not disable Python assertions.")
    with tempfile.TemporaryDirectory() as temp:
        compare(Path(sys.argv[1]), Path(sys.argv[2]), Path(temp))
