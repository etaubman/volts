import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  replayViewBatchCase,
  ViewBatchReducer,
  type ViewBatchBase,
} from "./view_batch.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");
const manifest = JSON.parse(
  readFileSync(join(root, "testing/fixtures/view-batch/manifest.json"), "utf8"),
) as { fixtures: Array<{ id: string; path: string }> };

interface RegressionCase {
  id: string;
  base: ViewBatchBase;
  frames: Array<Record<string, unknown>>;
  expected: {
    outcome: "commit" | "invalidate";
    checkpoint: string;
    keys: string[];
    steps: Array<{ outcome: string; checkpoint: string; keys: string[] }>;
  };
}

const cases = manifest.fixtures.map((entry) =>
  JSON.parse(readFileSync(join(root, entry.path), "utf8")),
) as RegressionCase[];

test("view-batch regression manifest lists six failure classes", () => {
  assert.equal(cases.length, 6);
});

for (const item of cases) {
  test(`view-batch regression: ${item.id}`, () => {
    const reducer = new ViewBatchReducer(item.base, true);
    for (let index = 0; index < item.frames.length; index += 1) {
      const outcome = reducer.apply(item.frames[index]!);
      const step = item.expected.steps[index]!;
      assert.equal(outcome, step.outcome, item.id);
      assert.equal(reducer.checkpoint, step.checkpoint, item.id);
      assert.deepEqual(reducer.visibleKeys(), step.keys, item.id);
      if (outcome === "invalidate") break;
    }
    const result = replayViewBatchCase(item.base, item.frames, true);
    assert.equal(result.outcome, item.expected.outcome, item.id);
    assert.deepEqual(result.keys, item.expected.keys, item.id);
    assert.equal(result.checkpoint, item.expected.checkpoint, item.id);
  });
}