/** Parse a fetch Response as JSON with readable errors when the body is HTML or plain text. */
export async function readJsonResponse(res: Response): Promise<unknown> {
  const url = res.url || "(unknown url)";
  const text = await res.text();
  const trimmed = text.trim();
  const contentType = res.headers.get("content-type") ?? "";

  if (!res.ok) {
    const snippet = trimmed.slice(0, 240).replace(/\s+/g, " ");
    throw new Error(`HTTP ${res.status} ${res.statusText} — ${url}${snippet ? `: ${snippet}` : ""}`);
  }

  const looksJson =
    contentType.includes("json") ||
    trimmed.startsWith("{") ||
    trimmed.startsWith("[");
  if (!looksJson) {
    const snippet = trimmed.slice(0, 120).replace(/\s+/g, " ");
    throw new Error(
      `Expected JSON from ${url} (Content-Type: ${contentType || "unknown"}) but got: ${snippet}`,
    );
  }

  try {
    return JSON.parse(text) as unknown;
  } catch (e) {
    const snippet = trimmed.slice(0, 120).replace(/\s+/g, " ");
    throw new Error(
      `Invalid JSON from ${url}: ${(e as Error).message}${snippet ? ` — body: ${snippet}` : ""}`,
    );
  }
}