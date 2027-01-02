import { expect, it } from "vitest";
import { watchCommand } from "./watch.js";

it("quotes the actual endpoint, topic and filter as single POSIX arguments", () => {
  const cmd = watchCommand("ws://127.0.0.1:9000/v1/ws", "td.orders", "/desk = 'FX' $(id)", "snapshot");
  expect(cmd).toContain("--endpoint 'ws://127.0.0.1:9000/v1/ws'");
  expect(cmd).toContain("watch 'td.orders' --stream --snapshot-only");
  expect(cmd).toContain("--where '/desk = '\\''FX'\\'' $(id)'");
});

it("never silently substitutes a source or includes credentials", () => {
  for (const endpoint of ["", "https://host", "ws://remote", "wss://user:token@host", "wss://host?token=a"]) {
    expect(() => watchCommand(endpoint, "orders", "", "follow")).toThrow();
  }
  expect(watchCommand("wss://host", "orders", "", "resume")).toContain("--follow --resume processed.json");
});
