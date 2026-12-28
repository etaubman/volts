import { expect, it, vi } from "vitest";

it("reports revisions and duplicate offsets per subscription and forwards snapshots", async () => {
  const scope = { onmessage: (_: MessageEvent) => {}, postMessage: vi.fn() };
  vi.stubGlobal("self", scope);
  try {
    await import("./worker.js");
    const send = (data: unknown) => scope.onmessage(new MessageEvent("message", { data }));
    send({ type: "wire" });
    send({ type: "unrecognized" });
    expect(scope.postMessage).not.toHaveBeenCalled();
    for (const sid of ["one", "one", "two"]) {
      send({ type: "wire", payload: { op: "PROGRESS", sid, through: { 0: "9007199254740993" } } });
    }
    expect(scope.postMessage.mock.calls.map(([value]) => value)).toEqual([
      { type: "stats", batchId: 0, revision: "1", applied: "1", duplicates: 0 },
      { type: "stats", batchId: 0, revision: "1", applied: "1", duplicates: 1 },
      { type: "stats", batchId: 0, revision: "2", applied: "2", duplicates: 1 },
    ]);
    const snapshot = { type: "snapshot", payload: { cut: "42" } };
    send(snapshot);
    expect(scope.postMessage).toHaveBeenLastCalledWith(snapshot);
  } finally {
    vi.unstubAllGlobals();
  }
});
