// Build the three views of the same examples the broker launcher runs.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile, writeFile } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = (path) => readFile(new URL(path, root), "utf8");
const catalog = JSON.parse(await read("examples/catalog.json"));
const site = "https://volts.ethantaubman.com/";
// Pin example source links to a commit that already exists. --check reuses the
// recorded pin so a later commit or a pull-request merge checkout stays stable.
async function sourceRevision() {
  if (process.argv.includes("--check")) {
    const current = await read("website/index.html");
    const pinned = current.match(/blob\/([0-9a-f]{40})\/examples\//);
    if (pinned) {
      execFileSync("git", ["cat-file", "-e", `${pinned[1]}^{commit}`]);
      return pinned[1];
    }
  }
  return execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim();
}
const revision = await sourceRevision();
const github = `https://github.com/etaubman/volts/blob/${revision}/`;
const html = (s) => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
const code = (label, text, path) => {
  const source = path
    ? `<span class="codebox-actions"><a class="source-link" href="${github}${path}" target="_blank" rel="noopener noreferrer">View on GitHub</a><button class="copy" type="button">Copy</button></span>`
    : `<button class="copy" type="button">Copy</button>`;
  return `<div class="codebox"><div><span>${html(label)}</span>${source}</div><pre tabindex="0"><code>${html(text)}</code></pre></div>`;
};
const link = (lang) => `[${lang.label}](#${lang.id})`;
const languages = new Set();
const examples = new Set();
const guide = [];
const markdown = [];
const repo = [catalog.map(link).join(" · ")];

for (const { id, label, tools, recipes } of catalog) {
  assert.match(id, /^[a-z]+$/);
  assert(!languages.has(id) && id !== "all", id);
  languages.add(id);
  // The launcher defaults to readings. The guide uses the first program
  // as a fallback when a language lacks the selected task.
  assert.equal(recipes[0].id, "readings");
  const sdk = id === "rust" ? "crates/volts-client" : "clients/" + id;
  const docs = id === "javascript" ? "[Wire protocol](../docs/protocol.md)" : `[${label} SDK](../${sdk}/README.md)`;
  const heading = ["cpp", "csharp"].includes(id) ? `<a id="${id}"></a>\n\n## ${label}` : "## " + label;
  repo.push(`${heading}\n\n${tools} [Run this set](${id}/run.sh) with \`./examples/run ${id} all\`. ${docs}`);
  const outputs = [];
  const rows = ["| Source | Run from the repository root | What to check |", "|---|---|---|"];
  for (const recipe of recipes) {
    const { file, title, check, output, notes } = recipe;
    assert(output && !output.includes("~~~"), file);
    assert(Array.isArray(notes) && notes.length >= 2 && notes.length <= 4, file);
    const name = `${id}-${recipe.id}`;
    assert.match(recipe.id, /^[a-z]+(?:-[a-z]+)*$/);
    assert.match(file, /^[\w-]+\.[\w]+$/);
    assert(!examples.has(name) && recipe.id !== "all", name);
    examples.add(name);
    const path = `examples/${id}/${file}`;
    // Keep one source string for both exports. Escape it only at the HTML
    // boundary so copying from the guide preserves the original operators.
    const source = (await read(path)).trimEnd();
    const cmd = `./examples/run ${id} ${recipe.id}`;
    const hash = "#examples/" + name;
    const walkthrough = notes.map((note) => `<li>${html(note)}</li>`).join("");
    rows.push(`| [${title}](${id}/${file}) | \`${cmd}\` | ${check} |`);
    outputs.push(`$ ${cmd}\n${output}`);
    guide.push(`<section class="recipe" data-language="${id}" data-label="${html(label)}" data-tools="${html(tools)}" data-task="${recipe.id}" data-title="${html(title)}">
<h2 id="${name}">${html(label)} · ${html(title)}<a class="anchor" href="${hash}" aria-label="Link to this example">#</a></h2>
<p>${html(check)}</p>
<ul class="example-notes">${walkthrough}</ul>
${code("Run from the repository root", cmd)}
<details class="example-output" open><summary>Sample output</summary><pre tabindex="0">${html(output)}</pre><p>Keys and long frames are abbreviated. Offsets assume a fresh broker.</p></details>
${code(path, source, path)}
</section>`);
    markdown.push(`### ${label} · ${title}

${check} ${tools}

${notes.map((note) => `- ${note}`).join("\n")}

~~~sh
${cmd}
~~~

Sample output with abbreviated keys and frames on a fresh broker

~~~text
${output}
~~~

[\`${path}\`](${site}${hash}) · [View on GitHub](${github}${path})

~~~${id}
${source}
~~~`);
  }
  repo.push(rows.join("\n"));
  repo.push(`<details>
<summary>Sample output for ${label}</summary>

Keys and long frames are abbreviated. Each command starts a fresh broker.

~~~text
${outputs.join("\n\n")}
~~~

</details>`);
}

// The Bash preflight reads data only. Keep the recipe allowlist usable even
// when Node, Cargo and the language-specific toolchain are missing.
const checks = catalog.flatMap(({ id, recipes }) =>
  recipes.map(recipe => {
    assert.match(recipe.id, /^[a-z][a-z0-9-]*$/);
    return id + " " + recipe.id;
  })).join("\n") + "\n";
const checkList = "examples/generated/preflight.txt";
if (process.argv.includes("--check")) {
  assert.equal(await read(checkList), checks, "Regenerate the recipe preflight list");
} else {
  await writeFile(new URL(checkList, root), checks);
}

// Only the marked ranges belong to this generator. Surrounding chapter
// text, cross-links and navigation are maintained by the guide authors.
for (const [path, blocks] of [
  ["examples/README.md", repo],
  ["website/index.html", guide],
  ["website/llms-full.txt", markdown],
]) {
  const start = "<!-- BEGIN EXAMPLES (scripts/sync-examples.mjs) -->";
  const end = "<!-- END EXAMPLES -->";
  const original = await read(path);
  const from = original.indexOf(start);
  const to = original.indexOf(end);
  assert(from >= 0 && to > from, "Missing example markers in " + path);
  const result = original.slice(0, from + start.length) + "\n\n" +
    blocks.join("\n\n") + "\n\n" + original.slice(to);
  if (result === original) continue;
  if (process.argv.includes("--check")) {
    console.error(`${path} is out of date. Run node scripts/sync-examples.mjs`);
    process.exitCode = 1;
  } else {
    await writeFile(new URL(path, root), result);
  }
}
console.log(`Read ${examples.size} programs in ${languages.size} languages.`);
