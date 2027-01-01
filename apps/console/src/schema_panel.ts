import { wireTopicSchema } from "./topic_schema.js";
import example from "../../../examples/generated/orders/manifest.json?raw";
import { bindings, parseManifest, readerIssues, samplePayload } from "./schema.js";

export function wireSchemaPanel() {
  const observed = wireTopicSchema();
  const source = document.querySelector<HTMLTextAreaElement>("#schema-source")!;
  const target = document.querySelector<HTMLTextAreaElement>("#schema-target")!;
  const status = document.getElementById("schema-status")!;
  const output = document.getElementById("schema-output")!;
  const links = ["ts", "rust"].map(id => document.querySelector<HTMLAnchorElement>("#schema-" + id)!);
  let revision = 0;

  function clear(): void {
    observed.compare();
    revision++;
    output.hidden = true;
    status.textContent = "Review required after edits";
    for (const link of links) link.removeAttribute("href");
  }
  function loadExample(): void {
    clear();
    source.value = example;
    const next = JSON.parse(example);
    next.schemaVersion = "1.1.0";
    next.fields.venue = { type: "string", maxLength: 8 };
    target.value = JSON.stringify(next, null, 2);
    status.textContent = "Local example · optional venue field";
  }

  loadExample();
  document.getElementById("schema-example")!.addEventListener("click", loadExample);
  for (const input of [source, target]) input.addEventListener("input", clear);
  document.getElementById("schema-review")!.addEventListener("click", async () => {
    clear();
    const id = revision;
    let stage = "Current";
    try {
      const old = parseManifest(source.value);
      stage = "Proposed";
      const next = parseManifest(target.value);
      stage = "Generation";
      if (!crypto.subtle) throw new Error("Use HTTPS or localhost for schema fingerprints");
      const code = await bindings(next);
      if (revision !== id) return;
      const current = readerIssues(old, next);
      const proposed = readerIssues(next, old);
      const parts = next.schemaVersion.split(".").map(Number);
      const previous = old.schemaVersion.split(".").map(Number);
      const index = parts.findIndex((part, i) => part !== previous[i]);
      const needsRevision = JSON.stringify(old) !== JSON.stringify(next) &&
        (index < 0 || parts[index] < previous[index]);
      for (const [name, issues] of [["current", current], ["proposed", proposed]] as const) {
        document.getElementById("schema-" + name)!.textContent = issues.join("\n") || "Compatible for declared fields";
      }
      document.getElementById("schema-sample")!.textContent = JSON.stringify(samplePayload(next), null, 2);
      document.getElementById("schema-hash")!.textContent = code.hash;
      status.textContent = needsRevision ? "$.schemaVersion · increment the revision before generation" :
        `${next.topic} · ${next.schemaId} · ${old.schemaVersion} → ${next.schemaVersion}`;
      for (const [i, body] of [code.ts, code.rust].entries()) {
        links[i].hidden = needsRevision;
        if (!needsRevision) links[i].href = "data:text/plain;charset=utf-8," + encodeURIComponent(body);
      }
      observed.compare(code.hash);
      output.hidden = false;
    } catch (error) {
      if (id === revision) status.textContent = stage + " · " + (error as Error).message;
    }
  });
  return observed.context;
}
