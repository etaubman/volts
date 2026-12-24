import { describe, expect, it } from "vitest";
import { classifyStreamEmpty } from "./stream_empty_state.js";

describe("classifyStreamEmpty", () => {
  it("prefers disconnected when websocket is down", () => {
    expect(
      classifyStreamEmpty({
        wsState: "disconnected",
        hasMessagesOnTopic: true,
        filterActive: false,
        sowRowCount: 3,
        tableFilteredEmpty: false,
      }),
    ).toBe("disconnected");
  });

  it("marks filtered empty when filter is active", () => {
    expect(
      classifyStreamEmpty({
        wsState: "connected",
        hasMessagesOnTopic: false,
        filterActive: true,
        sowRowCount: 0,
        tableFilteredEmpty: true,
      }),
    ).toBe("filtered");
  });

  it("marks no_events when connected with no filter", () => {
    expect(
      classifyStreamEmpty({
        wsState: "connected",
        hasMessagesOnTopic: false,
        filterActive: false,
        sowRowCount: 0,
        tableFilteredEmpty: false,
      }),
    ).toBe("no_events");
  });
});