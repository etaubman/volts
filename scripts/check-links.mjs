// Fail on broken internal links, anchors, and repo-relative GitHub/example paths.
// External URLs are fetched only with --external; failures are warnings.
import { readdir, readFile, stat } from "node:fs/promises";
import { existsSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join, resolve } from "node:path";

const root = fileURLToPath(new URL("..", import.meta.url));
const website = join(root, "website");
const live = process.argv.includes("--live");
const checkExternal = process.argv.includes("--external");
const originFlag = process.argv.find((arg) => arg.startsWith("--origin="));
const liveOrigin = (originFlag ? originFlag.slice("--origin=".length) : process.env.VOLTS_GUIDE_ORIGIN || "https://volts.ethantaubman.com").replace(/\/$/, "");

const broken = [];
const warnings = [];

function fail(kind, source, href, detail) {
  broken.push({ kind, source, href, detail });
}

function warn(kind, source, href, detail) {
  warnings.push({ kind, source, href, detail });
}

async function read(path) {
  return readFile(path, "utf8");
}

let remoteTags;
function remoteTagSet() {
  if (remoteTags) return remoteTags;
  remoteTags = new Set();
  try {
    const out = execFileSync("git", ["ls-remote", "--tags", "origin"], {
      cwd: root,
      encoding: "utf8",
    });
    for (const match of out.matchAll(/refs\/tags\/([^\s^]+)/g)) remoteTags.add(match[1]);
  } catch {
    // Local refs remain the primary check; a missing remote is not itself a broken tag.
  }
  return remoteTags;
}

async function tagExists(tag) {
  if (existsSync(join(root, `docs/releases/${tag}.md`))) return true;
  if (existsSync(join(root, ".git/refs/tags", tag))) return true;
  const packed = await read(join(root, ".git/packed-refs")).catch(() => "");
  if (packed.includes(`refs/tags/${tag}`)) return true;
  try {
    const listed = execFileSync("git", ["tag", "-l", tag], { cwd: root, encoding: "utf8" }).trim();
    if (listed.split("\n").includes(tag)) return true;
  } catch {
    // Fall through to the remote tag list.
  }
  return remoteTagSet().has(tag);
}

function idsFromHtml(html) {
  return new Set([...html.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]));
}

function collectHtmlRefs(html) {
  const refs = [];
  for (const m of html.matchAll(/\b(?:href|src)="([^"]+)"/g)) refs.push(m[1]);
  for (const m of html.matchAll(/\bcontent="(https:\/\/[^"]+)"/g)) refs.push(m[1]);
  return refs;
}

function collectMarkdownRefs(text) {
  return [...text.matchAll(/\[([^\]]*)\]\(([^)]+)\)/g)].map((m) => m[2]);
}

function headingSlugs(markdown) {
  const slugs = new Set();
  for (const line of markdown.split(/\n/)) {
    const m = line.match(/^#{1,6}\s+(.+)$/);
    if (!m) continue;
    const slug = m[1]
      .toLowerCase()
      .replace(/<[^>]+>/g, "")
      .replace(/[^\w\- ]+/g, "")
      .trim()
      .replace(/\s+/g, "-");
    slugs.add(slug);
  }
  return slugs;
}

function resolveRepoPath(href) {
  const url = new URL(href);
  const parts = url.pathname.replace(/^\//, "").split("/");
  if (parts[0] !== "etaubman" || parts[1] !== "volts") return null;
  if (parts.length === 2) return { kind: "repo" };
  if (parts[2] === "releases" && parts[3] === "tag") return { kind: "tag", tag: parts[4] };
  if (parts[2] === "pull" || parts[2] === "issues" || parts[2] === "commit") {
    return { kind: "remote", path: parts.slice(2).join("/") };
  }
  if ((parts[2] === "blob" || parts[2] === "tree") && parts.length >= 5) {
    return { kind: parts[2], path: parts.slice(4).join("/"), fragment: url.hash.slice(1) };
  }
  return { kind: "other", path: parts.slice(2).join("/") };
}

async function fileExists(path) {
  try {
    const info = await stat(path);
    return info.isFile() || info.isDirectory();
  } catch {
    return false;
  }
}

function apiSectionIds(html) {
  return [...html.matchAll(/\bid="(api-[^"]+)"/g)].map((m) => m[1]);
}

function assertApiAnchors(source, refs, staticIds, fragmentIds) {
  for (const href of refs) {
    const hash = href.startsWith("#")
      ? href
      : href.startsWith("https://volts.ethantaubman.com/#") || href.startsWith(`${liveOrigin}/#`)
        ? new URL(href).hash
        : "";
    if (!hash.startsWith("#api/")) continue;
    const section = hash.slice("#api/".length);
    if (!staticIds.has(section) && !fragmentIds.has(section)) {
      fail("api-anchor", source, href, `missing #${section} in static HTML and api-body.html`);
    }
  }
}

async function checkLocalSite() {
  const indexHtml = await read(join(website, "index.html"));
  const apiBody = await read(join(website, "api-body.html")).catch(() => "");
  const html = indexHtml + apiBody;
  const llms = await read(join(website, "llms.txt"));
  const full = await read(join(website, "llms-full.txt"));
  const staticIds = idsFromHtml(indexHtml);
  const fragmentIds = idsFromHtml(apiBody);
  const ids = new Set([...staticIds, ...fragmentIds]);
  assertApiAnchors("website/index.html", collectHtmlRefs(indexHtml), staticIds, fragmentIds);
  assertApiAnchors("website/llms.txt", collectMarkdownRefs(llms), staticIds, fragmentIds);
  assertApiAnchors("website/llms-full.txt", collectMarkdownRefs(full), staticIds, fragmentIds);
  if (![...staticIds].some((id) => id.startsWith("api-"))) {
    fail("api-anchor", "website/index.html", "#api", "static API page has no section stub ids");
  }
  for (const id of apiSectionIds(apiBody).filter((id) => /^api-(surfaces|cli-flag|cli-command|wire-op|capability|http-route|error-code|query-method|sdk-export|sdk-type|sdk-method|binary-codec)$/.test(id))) {
    if (!staticIds.has(id)) fail("api-anchor", "website/index.html", `#api/${id}`, "section stub missing from static HTML");
  }
  const sources = [
    ["website/index.html", collectHtmlRefs(html), html],
    ["website/llms.txt", collectMarkdownRefs(llms), llms],
    ["website/llms-full.txt", collectMarkdownRefs(full), full],
  ];

  for (const [source, refs] of sources) {
    for (const href of refs) {
      if (!href || href.startsWith("mailto:") || href.startsWith("data:")) continue;

      if (href.startsWith("#")) {
        checkHash(source, href, ids);
        continue;
      }

      if (href.startsWith("https://volts.ethantaubman.com")) {
        const url = new URL(href);
        if (url.hash) checkHash(source, url.hash, ids);
        const rel = url.pathname.replace(/^\//, "") || "index.html";
        if (rel !== "index.html" && !(await fileExists(join(website, rel)))) {
          fail("internal-file", source, href, `missing website/${rel}`);
        }
        continue;
      }

      if (href.startsWith("https://github.com/etaubman/volts")) {
        await checkGithub(source, href);
        continue;
      }

      if (/^https?:\/\//.test(href)) {
        if (checkExternal) await checkHttp(source, href);
        continue;
      }

      if (href.startsWith("../") || href.startsWith("./") || href.startsWith("docs/") || href.startsWith("examples/")) {
        const base = source.startsWith("website/") ? website : root;
        const target = resolve(dirname(join(root, source)), href.split("#")[0]);
        if (!target.startsWith(root) || !(await fileExists(target))) {
          fail("repo-relative", source, href, `missing ${href}`);
        }
        continue;
      }

      const local = href.split("#")[0].split("?")[0];
      if (local && !(await fileExists(join(website, local)))) {
        fail("internal-file", source, href, `missing website/${local}`);
      }
    }
  }

  const examples = [...html.matchAll(/(?:^|[\s"'`>(])(examples\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_./-]+\.[A-Za-z0-9]+)/g)].map((m) => m[1]);
  for (const rel of new Set(examples)) {
    if (!(await fileExists(join(root, rel)))) fail("examples", "website/index.html", rel, "missing example path");
  }
  for (const source of ["website/llms.txt", "website/llms-full.txt"]) {
    const text = await read(join(root, source));
    for (const rel of new Set([...text.matchAll(/examples\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\.(?:rs|mts|mjs|cpp|java|json|py|cs|c)(?![A-Za-z0-9])/g)].map((m) => m[0]))) {
      if (!(await fileExists(join(root, rel)))) fail("examples", source, rel, "missing example path");
    }
  }
}

function checkHash(source, href, ids) {
  const raw = href.slice(1);
  if (!raw || raw === "main") return;
  if (raw.includes("/")) {
    const [chapter, section] = raw.split("/");
    if (!ids.has("page-" + chapter)) fail("anchor", source, href, `missing page-${chapter}`);
    else if (!ids.has(section)) fail("anchor", source, href, `missing #${section}`);
    return;
  }
  if (!ids.has(raw) && !ids.has("page-" + raw)) fail("anchor", source, href, "missing id");
}

async function checkGithub(source, href) {
  const parsed = resolveRepoPath(href);
  if (!parsed) {
    fail("github", source, href, "unrecognized GitHub URL");
    return;
  }
  if (parsed.kind === "repo" || parsed.kind === "remote") return;
  if (parsed.kind === "tag") {
    if (!(await tagExists(parsed.tag))) {
      fail("github-tag", source, href, `unknown tag ${parsed.tag}`);
    }
    return;
  }
  const target = join(root, parsed.path);
  if (!(await fileExists(target))) {
    fail("github-path", source, href, `missing ${parsed.path}`);
    return;
  }
  if (parsed.fragment) {
    if (/^L\d+/.test(parsed.fragment)) {
      const text = await read(target);
      const lines = text.split(/\n/).length;
      const nums = [...parsed.fragment.matchAll(/L(\d+)/g)].map((m) => Number(m[1]));
      if (nums.some((n) => n < 1 || n > lines)) {
        fail("github-line", source, href, `line outside 1..${lines}`);
      }
      return;
    }
    if (parsed.path.endsWith(".md")) {
      const slugs = headingSlugs(await read(target));
      if (!slugs.has(parsed.fragment)) fail("github-anchor", source, href, `missing heading #${parsed.fragment}`);
    }
  }
}

async function checkHttp(source, href) {
  try {
    const response = await fetch(href, { method: "GET", redirect: "follow" });
    if (response.status >= 400) warn("external", source, href, `HTTP ${response.status}`);
  } catch (error) {
    warn("external", source, href, error.message);
  }
}

async function checkLive() {
  const response = await fetch(liveOrigin + "/", { headers: { "user-agent": "volts-link-check" } });
  if (!response.ok) {
    fail("live", liveOrigin, liveOrigin, `HTTP ${response.status}`);
    return;
  }
  const html = await response.text();
  const fragmentResponse = await fetch(liveOrigin + "/api-body.html", { headers: { "user-agent": "volts-link-check" } });
  const fragment = fragmentResponse.ok ? await fragmentResponse.text() : "";
  if (!fragmentResponse.ok) fail("live-file", "live:/", "/api-body.html", `HTTP ${fragmentResponse.status}`);
  const staticIds = idsFromHtml(html);
  const fragmentIds = idsFromHtml(fragment);
  const ids = new Set([...staticIds, ...fragmentIds]);
  assertApiAnchors("live:/", collectHtmlRefs(html), staticIds, fragmentIds);
  for (const href of collectHtmlRefs(html)) {
    if (href.startsWith("#")) checkHash("live:/", href, ids);
    else if (href.startsWith("https://github.com/etaubman/volts")) await checkGithub("live:/", href);
    else if (href.startsWith("/") || (!href.startsWith("http") && !href.startsWith("#"))) {
      const path = href.replace(/^\//, "").split("#")[0];
      if (!path) continue;
      const liveUrl = new URL(path, liveOrigin + "/");
      try {
        const asset = await fetch(liveUrl, { method: "GET", headers: { "user-agent": "volts-link-check" } });
        if (asset.status >= 400) fail("live-file", "live:/", href, `HTTP ${asset.status}`);
      } catch (error) {
        fail("live-file", "live:/", href, error.message);
      }
    }
  }
  for (const name of ["llms.txt", "llms-full.txt"]) {
    const text = await (await fetch(`${liveOrigin}/${name}`, { headers: { "user-agent": "volts-link-check" } })).text();
    assertApiAnchors(`live:/${name}`, collectMarkdownRefs(text), staticIds, fragmentIds);
    for (const href of collectMarkdownRefs(text)) {
      if (href.startsWith("#")) checkHash(`live:/${name}`, href, ids);
      else if (href.startsWith(`${liveOrigin}/#`) || href.startsWith("https://volts.ethantaubman.com/#")) checkHash(`live:/${name}`, new URL(href).hash, ids);
      else if (href.startsWith("https://github.com/etaubman/volts")) await checkGithub(`live:/${name}`, href);
      else if (!/^https?:\/\//.test(href)) {
        const resolved = new URL(href, `${liveOrigin}/${name}`);
        try {
          const asset = await fetch(resolved, { headers: { "user-agent": "volts-link-check" } });
          if (asset.status >= 400) fail("live-relative", `live:/${name}`, href, `HTTP ${asset.status} ${resolved}`);
        } catch (error) {
          fail("live-relative", `live:/${name}`, href, error.message);
        }
      }
    }
  }
}

await checkLocalSite();
if (live) await checkLive();

if (warnings.length) {
  console.warn(`Link check warnings (${warnings.length}):`);
  for (const item of warnings) console.warn(`  ${item.kind} ${item.source} ${item.href} — ${item.detail}`);
}
if (broken.length) {
  console.error(`Broken links (${broken.length}):`);
  for (const item of broken) console.error(`  ${item.kind} ${item.source} ${item.href} — ${item.detail}`);
  process.exit(1);
}
console.log(`Link check passed${live ? " (local + live)" : " (local)"}`);
