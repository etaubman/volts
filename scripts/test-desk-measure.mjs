import assert from "node:assert/strict";
import { loadFrozenThresholds, scoreDeskLoad } from "./lib/bench-rescore.mjs";

const frozen = await loadFrozenThresholds("docs/desk-performance/frozen-thresholds.json");
const readers = Array.from({ length: 10 }, (_, user) => ({
  user, slow: false, rejoin: user === 0, resume: 1, repaired: 5000000001,
  drained: 31000000000, agesNs: [0, 0, 0, 0], paints: [[2, 0, 146, []]],
}));
const doc = {
  configuration: { users: 10, seconds: 1, market: 840, protected: 1, measure: "D1" },
  socketsReady: 10, universe: { books: 40, symbols: 5000, visible: 80, overscanPerSide: 20 },
  measurement: { scenario: "D1", readers, start: 0, end: 1e9, periodNs: 250000000,
    quoteAckNs: Array(840).fill(1), changed: { samples: 0 } },
  verifiedAtDrain: 10, status: "reconciled", expectedCritical: 10, observedCritical: 10,
};
const score = (id) => scoreDeskLoad(doc, frozen).find((r) => r.thresholdId === id).verdict;
const pooled = "all-user-stricter-pooled-p99";
const steady = "healthy-reader-steady-age";
for (const id of [pooled, steady, "repair-p99", "drain"]) assert.equal(score(id), "PASS");
assert.equal(score("changed-row-display-p99"), "INVALID");
const display = "changed-row-display-p99";
doc.measurement.quoteCommitNs = Array(840).fill(1);
doc.measurement.commitToReceipt = { samples: 1, p99Ns: 1 };
doc.measurement.changed = { samples: 1, p99Ns: 2 };
readers[0].paints[0][3].push([21, 0, 2, 2, true, true]);
assert.equal(score(display), "PASS");
doc.measurement.commitToReceipt.p99Ns = 2;
assert.equal(score(display), "INVALID");
doc.measurement.commitToReceipt.p99Ns = 1;
doc.measurement.quoteCommitNs[800] = 2;
for (const id of [display, pooled, steady]) assert.equal(score(id), "INVALID");
delete doc.measurement.quoteCommitNs;
assert.equal(score(display), "INVALID");
delete doc.measurement.commitToReceipt;
function stall(reader) {
  reader.paints = [];
  reader.agesNs = [249999999, 499999999, 749999999, 999999999];
}
doc.socketsReady = 1;
assert.equal(score(pooled), "INVALID");
doc.socketsReady = 10;
stall(readers[0]);
assert.equal(score(pooled), "FAIL");
assert.equal(score(steady), "PASS");
stall(readers[1]);
assert.equal(score(steady), "FAIL");
readers[0].repaired++;
assert.equal(score("repair-p99"), "FAIL");
readers[0].repaired = null;
assert.equal(score("repair-p99"), "INVALID");
readers[0].drained++;
assert.equal(score("drain"), "FAIL");
readers[0].drained = null;
assert.equal(score("drain"), "FAIL");
doc.configuration.measure = doc.measurement.scenario = "D3";
assert.equal(score("drain"), "INVALID");
readers[1].agesNs = [];
assert.equal(score(pooled), "INVALID");
readers.pop();
for (const id of [pooled, steady, "repair-p99", "drain"]) assert.equal(score(id), "INVALID");
delete doc.measurement;
for (const id of [pooled, steady, "repair-p99", "drain"]) assert.equal(score(id), "INVALID");
doc.mixedCounts = {
  fillsAck: 1, fillsSent: 1, fillsIngress: 1, fillsElapsedNs: 1052631579,
  quotesAck: 840, quotesSent: 840, quotesIngress: 840, quotesElapsedNs: 1000000000,
};
assert.equal(score("rate-gate"), "FAIL");
doc.mixedCounts.fillsElapsedNs--;
assert.equal(score("rate-gate"), "PASS");
doc.mixedCounts.fillsSent = doc.mixedCounts.fillsAck = 0;
assert.equal(score("rate-gate"), "FAIL");
