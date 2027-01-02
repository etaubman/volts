import { expect, it } from "vitest";
import example from "../../../examples/generated/orders/manifest.json?raw";
import expectedTs from "../../../examples/generated/orders/topic.ts?raw";
import expectedRust from "../../../examples/generated/orders/topic.rs?raw";
import { bindings, parseManifest, readerIssues, samplePayload } from "./schema.js";

const base = parseManifest(example);
function edit(change: (doc: any) => void) {
  const doc = JSON.parse(example);
  change(doc);
  return parseManifest(JSON.stringify(doc));
}

it("matches both checked-in CLI codecs byte for byte", async () => {
  const code = await bindings(base);
  expect(code.ts).toBe(expectedTs);
  expect(code.rust).toBe(expectedRust);
  expect(samplePayload(base).leavesQty).toBe("9007199254740993");
});

it("keeps absence, null and exact values distinct in both directions", () => {
  const next = edit(doc => {
    doc.fields.venue = { type: "string", required: true };
    doc.fields.limitPrice.nullable = false;
    doc.fields.symbol.maxLength = 5;
    doc.fields.status.values.push("CLOSED");
  });
  expect(readerIssues(base, next).join(" ")).toMatch(/status.values.*venue/);
  const issues = readerIssues(next, base).join(" ");
  expect(issues).toContain("$.fields.venue · required field absent");
  expect(issues).toContain("$.fields.symbol.maxLength");
  expect(issues).toContain("$.fields.limitPrice.nullable");
  const renamed = edit(doc => { doc.fields.instrument = doc.fields.symbol; delete doc.fields.symbol; });
  expect(readerIssues(base, renamed).join(" ")).toContain("$.fields.symbol");
  expect(readerIssues(renamed, base).join(" ")).toContain("$.fields.instrument");
});

it("rejects defaults, unsafe identifiers, unions, collisions and unknown constraints", () => {
  for (const name of ["constructor", "a-b", "class", "dyn", "orderid"]) {
    expect(() => edit(doc => { doc.fields[name] = { type: "string" }; })).toThrow("unsafe");
  }
  expect(() => edit(doc => { doc.fields.status.type = ["boolean", "string"]; })).toThrow("$.fields.status.type");
  expect(() => edit(doc => { doc.fields.symbol.default = null; })).toThrow("$.fields.symbol.default");
  expect(() => edit(doc => { doc.fields.limitPrice.scale = 19; })).toThrow("$.fields.limitPrice.scale");
  expect(() => parseManifest(example.replace("{", '{"key":"orderId",'))).toThrow("duplicate");
  expect(() => edit(doc => { doc.fields.leavesQty.wire = "float"; })).toThrow("decimal-string");
});

it("generates exact optional nullable types and validates revisions", async () => {
  const next = edit(doc => {
    doc.fields.tag = { type: "boolean", nullable: true };
    doc.fields.limitPrice.scale = 0;
    doc.fields.status.immutable = true;
  });
  expect((await bindings(next)).ts).toContain("tag?: boolean | null");
  expect(samplePayload(next).limitPrice).toBe("1");
  expect(readerIssues(base, next).join(" ")).toContain(".immutable");
  expect(() => edit(doc => { doc.schemaVersion = "01.1.0"; })).toThrow("$.schemaVersion");
});
