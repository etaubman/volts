// Write ROADMAP.md from website/data/roadmap.json. The guide page is rendered by rewrite-docs.mjs.
import { writeFile } from "node:fs/promises";
import { loadRoadmap, renderRoadmapMarkdown } from "./roadmap-page.mjs";

const root = new URL("../", import.meta.url);
const data = await loadRoadmap(root);
await writeFile(new URL("ROADMAP.md", root), renderRoadmapMarkdown(data));
console.log("Wrote ROADMAP.md from website/data/roadmap.json");
