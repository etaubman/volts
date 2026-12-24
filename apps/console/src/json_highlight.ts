import { escapeHtml } from "./cluster_health.js";

/**
 * Highlight serialized inspector data while preserving its original spacing
 * and escapes. Broker strings can contain markup, so escape each token
 * before surrounding it with a trusted span. CSS supplies the theme colors.
 */
export function highlightJson(json: string, theme: "light" | "dark"): string {
  let out = "";
  let i = 0;
  const len = json.length;

  const span = (text: string, cls: string) =>
    `<span class="json-${cls}">${escapeHtml(text)}</span>`;

  while (i < len) {
    const ch = json[i]!;
    if (ch === '"') {
      let j = i + 1;
      let escaped = false;
      while (j < len) {
        const c = json[j]!;
        if (escaped) {
          escaped = false;
        } else if (c === "\\") {
          escaped = true;
        } else if (c === '"') {
          break;
        }
        j++;
      }
      const str = json.slice(i, j + 1);
      let k = j + 1;
      while (k < len && (json[k] === " " || json[k] === "\n" || json[k] === "\r" || json[k] === "\t")) {
        k++;
      }
      const isKey = json[k] === ":";
      out += span(str, isKey ? "key" : "string");
      i = j + 1;
      continue;
    }
    if (ch === "t" && json.startsWith("true", i)) {
      out += span("true", "boolean");
      i += 4;
      continue;
    }
    if (ch === "f" && json.startsWith("false", i)) {
      out += span("false", "boolean");
      i += 5;
      continue;
    }
    if (ch === "n" && json.startsWith("null", i)) {
      out += span("null", "null");
      i += 4;
      continue;
    }
    if ((ch >= "0" && ch <= "9") || ch === "-") {
      let j = i + 1;
      while (j < len && /[0-9.eE+-]/.test(json[j]!)) {
        j++;
      }
      out += span(json.slice(i, j), "number");
      i = j;
      continue;
    }
    out += escapeHtml(ch);
    i++;
  }

  void theme;
  return out;
}

export function formatInspectableJson(value: unknown): string {
  return JSON.stringify(value, null, 2);
}