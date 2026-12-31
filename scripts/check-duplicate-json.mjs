// Reject duplicate object members in copyable JSON, JSONL and JavaScript objects.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const findings = [];

function skipWs(text, i) {
  while (i < text.length && /\s/.test(text[i])) i++;
  return i;
}

function parseString(text, i) {
  if (text[i] !== '"') throw new Error("string");
  let out = "";
  i++;
  while (i < text.length) {
    const ch = text[i++];
    if (ch === '"') return [out, i];
    if (ch === "\\") i++;
    else out += ch;
  }
  throw new Error("unterminated string");
}

function scanValue(text, i, path, source) {
  i = skipWs(text, i);
  const ch = text[i];
  if (ch === "{") return scanObject(text, i, path, source);
  if (ch === "[") return scanArray(text, i, path, source);
  if (ch === '"') return parseString(text, i);
  while (i < text.length && !",}]".includes(text[i]) && !/\s/.test(text[i])) i++;
  return [null, i];
}

function scanObject(text, i, path, source) {
  i++;
  const seen = new Set();
  i = skipWs(text, i);
  if (text[i] === "}") return [null, i + 1];
  while (i < text.length) {
    i = skipWs(text, i);
    const [key, afterKey] = parseString(text, i);
    if (seen.has(key)) findings.push(`${source}: duplicate member ${path}.${key}`);
    seen.add(key);
    i = skipWs(text, afterKey);
    if (text[i] !== ":") throw new Error("colon");
    [, i] = scanValue(text, i + 1, `${path}.${key}`, source);
    i = skipWs(text, i);
    if (text[i] === ",") {
      i++;
      continue;
    }
    if (text[i] === "}") return [null, i + 1];
    throw new Error("object end");
  }
  throw new Error("unterminated object");
}

function scanArray(text, i, path, source) {
  i++;
  let n = 0;
  i = skipWs(text, i);
  if (text[i] === "]") return [null, i + 1];
  while (i < text.length) {
    [, i] = scanValue(text, i, `${path}[${n++}]`, source);
    i = skipWs(text, i);
    if (text[i] === ",") {
      i++;
      continue;
    }
    if (text[i] === "]") return [null, i + 1];
    throw new Error("array end");
  }
  throw new Error("unterminated array");
}

function scanJsonText(text, source) {
  const trimmed = text.trim();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return;
  try {
    scanValue(trimmed, 0, "$", source);
  } catch {
    // Incomplete or non-JSON samples are ignored; duplicates still report.
  }
}

function decodeHtml(text) {
  return text
    .replaceAll("&quot;", '"')
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&amp;", "&")
    .replace(/<[^>]+>/g, "");
}

function scanHtml(html, source) {
  for (const match of html.matchAll(/<pre[^>]*>([\s\S]*?)<\/pre>/g)) {
    const body = decodeHtml(match[1]).trim();
    if (body.startsWith("{") || body.startsWith("[")) scanJsonText(body, source);
    for (const [n, line] of body.split("\n").entries()) {
      if (line.trim().startsWith("{") && line.trim().endsWith("}")) scanJsonText(line, `${source} jsonl ${n + 1}`);
    }
  }
}

function scanJsObjects(text, source) {
  for (const match of text.matchAll(/\{[^{}]*\}/g)) {
    const keys = [];
    for (const key of match[0].matchAll(/(?:^|[,{])\s*(?:["']([^"']+)["']|([A-Za-z_][\w]*))\s*:/g)) {
      keys.push(key[1] || key[2]);
    }
    const seen = new Set();
    for (const key of keys) {
      if (seen.has(key)) findings.push(`${source}: duplicate JavaScript member ${key}`);
      seen.add(key);
    }
  }
}

async function walk(dir, pred, acc = []) {
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (["node_modules", "target", ".git"].includes(entry.name)) continue;
      await walk(path, pred, acc);
    } else if (pred(path)) acc.push(path);
  }
  return acc;
}

scanHtml(await readFile(join(root, "website/index.html"), "utf8"), "website/index.html");
for (const file of await walk(join(root, "website/js"), (p) => p.endsWith(".js"))) {
  scanJsObjects(await readFile(file, "utf8"), file.slice(root.length));
}
for (const file of await walk(join(root, "examples"), (p) => /\.(json|jsonl|mjs)$/.test(p))) {
  const text = await readFile(file, "utf8");
  if (file.endsWith(".json")) scanJsonText(text, file.slice(root.length));
  else if (file.endsWith(".jsonl")) {
    for (const [n, line] of text.split("\n").entries()) if (line.trim()) scanJsonText(line, `${file.slice(root.length)}:${n + 1}`);
  } else scanJsObjects(text, file.slice(root.length));
}

if (findings.length) {
  console.error(findings.join("\n"));
  process.exit(1);
}
console.log("No duplicate JSON or JavaScript object members in copyable examples.");
