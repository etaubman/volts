import assert from "node:assert/strict";
import test from "node:test";
import { loadFrozenThresholds, scorePacedTrackA } from "./lib/bench-rescore.mjs";

const frozen = await loadFrozenThresholds("docs/desk-performance/frozen-thresholds.json");

function fixture() {
  const arm = enabled => ({
    enabled, acks: 100, elapsed_s: 1, offered_per_s: 100, warmup: 80,
    cpu_s: enabled ? 0.8 : 1, rss_bytes: 1024,
    lanes: [{ acks: 100, sent_in_window: 100, in_window: 100,
      levels: { WRITTEN: 100 }, p99_ms: enabled ? 1.05 : 1 }],
    gather: { readyItems: enabled ? 180 : 0 },
  });
  const rounds = enabled => (_, i) => ({
    order: i % 2 ? ["candidate", "control"] : ["control", "candidate"],
    control: arm(false), candidate: arm(enabled),
  });
  return { host: "fixture", revision: "test", binary_sha256: "test", mode: "journal",
    rounds: 5, seconds: 1, publishers: 1, rate: 100,
    pairs: Array.from({ length: 5 }, rounds(true)),
    noise: Array.from({ length: 2 }, rounds(false)) };
}

const verdicts = d => scorePacedTrackA(d, frozen).map(r => r.verdict);
test("CPU and p99 include the frozen boundaries, never claim capacity", () => {
  const doc = fixture();
  assert.deepEqual(verdicts(doc), ["INVALID", "PASS", "PASS"]);
  for (const r of doc.pairs) {
    r.candidate.cpu_s += 0.001;
    r.candidate.lanes[0].p99_ms += 0.001;
  }
  assert.deepEqual(verdicts(doc), ["INVALID", "FAIL", "FAIL"]);
});

test("a single invalid arm invalidates the campaign", () => {
  for (const change of [
    d => d.noise.pop(), d => d.pairs.pop(), d => d.mode = "strict",
    d => d.pairs[0].order.reverse(), d => d.noise[0].control.enabled = true,
    d => d.pairs[0].control.offered_per_s++, d => d.pairs[1].candidate.acks--,
    d => d.pairs[2].control.lanes[0].sent_in_window = 94,
    d => d.pairs[2].candidate.lanes[0].in_window = 94,
    d => d.pairs[3].candidate.gather.readyItems = 0,
    d => d.pairs[4].candidate.lanes[0].levels = { APPLIED: 100 },
  ]) {
    const doc = fixture();
    change(doc);
    assert.deepEqual(verdicts(doc), ["INVALID", "INVALID", "INVALID"], String(change));
  }
});

test("absent CPU and adverse p99 rounds remain visible", () => {
  const doc = fixture();
  delete doc.pairs[0].candidate.cpu_s;
  doc.pairs[1].candidate.lanes[0].p99_ms = 9;
  const [, cpu, tail] = scorePacedTrackA(doc, frozen);
  assert.equal(cpu.verdict, "INVALID");
  assert.match(tail.reason, /Outside gate in rounds 2/);
  assert.match(tail.reason, /descriptive/);
});
