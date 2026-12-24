import { describe, expect, it } from "vitest";
import { readJsonResponse } from "./fetch_json.js";

function mockResponse(
  init: Partial<{ ok: boolean; status: number; statusText: string; url: string; contentType: string }>,
  body: string,
): Response {
  return {
    ok: init.ok ?? true,
    status: init.status ?? 200,
    statusText: init.statusText ?? "OK",
    url: init.url ?? "http://127.0.0.1:19855/admin/v1/sql",
    headers: {
      get: (k: string) => (k.toLowerCase() === "content-type" ? (init.contentType ?? "") : null),
    },
    text: async () => body,
  } as Response;
}

describe("readJsonResponse", () => {
  it("parses JSON objects", async () => {
    const body = await readJsonResponse(mockResponse({}, '{"rows":[]}'));
    expect(body).toEqual({ rows: [] });
  });

  it("rejects HTML error pages with status and url", async () => {
    await expect(
      readJsonResponse(
        mockResponse({ ok: false, status: 404, statusText: "Not Found" }, "<!doctype html><html>"),
      ),
    ).rejects.toThrow(/HTTP 404.*19855/);
  });

  it("rejects 200 HTML that is not JSON", async () => {
    await expect(
      readJsonResponse(
        mockResponse({ contentType: "text/html" }, "<!doctype html><title>SPA</title>"),
      ),
    ).rejects.toThrow(/Expected JSON/);
  });
});
it("includes a bounded diagnostic for malformed JSON", async () => {
  const invalid = '{"key":' + "x".repeat(500) + "private-tail";
  const result = readJsonResponse(mockResponse({ contentType: "application/json" }, invalid));
  await expect(result).rejects.toThrow(/Invalid JSON.*body: \{"key":/);
  await expect(result).rejects.not.toThrow("private-tail");
});
