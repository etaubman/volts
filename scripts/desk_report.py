"""Render unrounded desk evidence from the campaign and Q01 rescore output."""

import hashlib
import json
from pathlib import Path
import sys


def render(folder):
    manifest = json.loads((folder / "manifest.json").read_text())
    results = json.loads((folder / "scores.json").read_text())["results"]
    print("# Desk measurement runs")
    print()
    print(f"Revision `{manifest['revision']}` on {manifest['host']}, {manifest['platform']}.")
    print(f"Broker SHA-256 `{manifest['binarySha256']}`.")
    print("All durations below are nanoseconds. P99 with fewer than 10,000 samples is descriptive.")
    print("For each duration the first two runs are A/A, followed by A/B and B/A.")
    print("The remaining runs compare instrumentation off/on and exercise drain scenarios.")
    print()
    print("| Run | Legacy n | Legacy p99 | Repeated | Changed n | Changed p99 | Commit to receipt p99 | Delivery lower p99 | Publish to receipt p99 | Apply p99 | Wait p99 | Late p99 | Paints in window | Interval p99 | Late paints | Missed |")
    print("|" + "---|" * 16)
    gates = []
    hashes = []
    for run, result in zip(manifest["runs"], results, strict=True):
        path = folder / Path(run["file"]).name
        if Path(result["file"]).name != path.name:
            raise ValueError("rescore order differs from manifest")
        raw = path.read_bytes()
        hashes.append(f"{hashlib.sha256(raw).hexdigest()}  {path.name}")
        doc = json.loads(raw)
        m = doc.get("measurement", {})
        fields = [path.stem, m.get("original", {}).get("samples", doc.get("display", {}).get("samples")),
                  m.get("original", {}).get("p99Ns"), m.get("replay", {}).get("samples"),
                  m.get("changed", {}).get("samples")]
        for name in ("changed", "commitToReceipt", "commitToReceiptLower", "publishToReceipt", "receiptToApply",
                     "applyToTick", "late"):
            fields.append(m.get(name, {}).get("p99Ns"))
        fields.extend([m.get("intervals", {}).get("samples"), m.get("intervals", {}).get("p99Ns"),
                       m.get("latePaints"), m.get("missed")])
        print("| " + " | ".join(str(v) if v is not None else "—" for v in fields) + " |")
        for row in result["rows"]:
            gates.append([path.stem, row["thresholdId"], row["verdict"], row.get("measured", ""),
                          row.get("reason", "")])
    print()
    print("## Q01 verdicts")
    print()
    print("| Run | Gate | Verdict | Measurement | Qualification |")
    print("|---|---|---|---|---|")
    for row in gates:
        print("| " + " | ".join(row) + " |")
    print()
    print("## Raw file hashes")
    print()
    print("```text")
    print("\n".join(hashes))
    print("```")


if __name__ == "__main__":
    render(Path(sys.argv[1]))
