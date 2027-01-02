import { expect, it, vi } from "vitest";
import { ConsoleWorkerBridge, type WorkerStatsMessage } from "./worker_bridge.js";

it("Q21-05 drains every trace batch, fences stale responses and forgets detached history", async () => {
  const outbound: WorkerStatsMessage[] = [];
  const scope = {
    onmessage: (_event: MessageEvent) => {},
    postMessage: (message: WorkerStatsMessage) => outbound.push(message),
  };
  vi.stubGlobal("self", scope);
  vi.useFakeTimers();
  try {
    await import("./worker.js");
    const sent: number[] = [];
    const transport = {
      onmessage: (_event: MessageEvent) => {},
      postMessage: (data: { batchId: number }) => {
        sent.push(data.batchId);
        scope.onmessage(new MessageEvent("message", { data }));
      },
    };
    const commits: WorkerStatsMessage[] = [];
    const bridge = new ConsoleWorkerBridge(transport as unknown as Worker, stats => commits.push(stats));
    const reply = (data: WorkerStatsMessage) => transport.onmessage(new MessageEvent("message", { data }));
    for (let cycle = 0; cycle < 3; cycle++) {
      bridge.enqueue({ op: "SNAPSHOT_BEGIN", sid: "book", epoch: 1, cut: { 0: "0" } });
      bridge.enqueue({ op: "SNAPSHOT_END", sid: "book", epoch: 1 });
      const distinct = new Set<number>();
      for (let n = 0; n < 5500; n++) {
        const index = n % 5000;
        distinct.add(index);
        bridge.enqueue({ op: "UPSERT", sid: "book", epoch: 1, key: "S" + index,
          offset: String(9007199254740993n + BigInt(index)), data: { filled: String(n) } });
      }
      vi.advanceTimersByTime(51);
      expect(outbound.map(message => message.batchId)).toEqual(sent);
      expect(sent.length).toBeGreaterThan(1);
      const latest = outbound.at(-1)!;
      expect(latest).toMatchObject({ applied: String(distinct.size), duplicates: 5500 - distinct.size });
      for (const data of outbound) reply(data);
      bridge.commitStatsOnPaint();
      expect(commits.pop()).toEqual(latest);
      bridge.reset();
      reply(latest);
      bridge.commitStatsOnPaint();
      expect(commits).toEqual([]);
      reply(outbound.at(-1)!);
      bridge.commitStatsOnPaint();
      expect(commits.pop()).toMatchObject({ applied: "0", revision: "0", duplicates: 0 });
      sent.length = outbound.length = 0;
      expect(vi.getTimerCount()).toBe(0);
    }
  } finally {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  }
});
