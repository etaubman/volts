import { describe, expect, it } from "vitest";
import { highlightJson } from "./json_highlight.js";

describe("json syntax highlighter", () => {
  it("wraps tokens and escapes HTML in strings", () => {
    const raw = '{\n  "key": "<img onerror=alert(1)>",\n  "n": 42,\n  "ok": true,\n  "x": null\n}';
    const html = highlightJson(raw, "dark");
    expect(html).toContain('class="json-key"');
    expect(html).toContain('class="json-string"');
    expect(html).toContain('class="json-number"');
    expect(html).toContain('class="json-boolean"');
    expect(html).toContain('class="json-null"');
    expect(html).not.toContain("<img");
    expect(html).toContain("&lt;img");
  });
});