// Render the Roadmap page body from website/data/roadmap.json.
import { readFile } from "node:fs/promises";

const html = (s) => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");

export async function loadRoadmap(root = new URL("../", import.meta.url)) {
  return JSON.parse(await readFile(new URL("website/data/roadmap.json", root), "utf8"));
}

function prLinks(prs) {
  if (!prs?.length) return "—";
  return prs.map((pr) => `<a href="${html(pr.url)}">#${html(pr.number)}</a>`).join(", ");
}

function resultsText(results) {
  if (!results) return "Not yet measured";
  return results.summary;
}

function allPhases(data) {
  return [
    ...data.supporting.deskFoundation,
    ...data.supporting.deskIntegration,
    ...data.supporting.perfBaseline,
    ...data.supporting.perfIntegration,
    ...data.enhancements.flatMap((item) => item.phases),
  ];
}

function phaseStatus(data, id) {
  return allPhases(data).find((phase) => phase.id === id)?.status ?? "Planned";
}

function stepStatus(data, step) {
  if (step.enhancement) {
    return data.enhancements.find((item) => item.id === step.enhancement)?.status ?? "Planned";
  }
  const statuses = (step.statusFrom ?? []).map((id) => phaseStatus(data, id));
  if (statuses.includes("In progress")) return "In progress";
  if (statuses.includes("Blocked")) return "Blocked";
  if (statuses.length && statuses.every((status) => status === "Default")) return "Default";
  if (statuses.length && statuses.every((status) => status === "Shipped, behind flag" || status === "Default")) {
    return "Shipped, behind flag";
  }
  return "Planned";
}

function heading(id, text, level = 2) {
  const tag = `h${level}`;
  return `<${tag} id="${html(id)}">${html(text)}<a aria-label="Link to ${html(text)}" class="anchor" href="#roadmap/${html(id)}">#</a></${tag}>`;
}

function coverageTable(data) {
  const coverage = data.testCoverage;
  if (!coverage) return "";
  const rows = coverage.rows.map((row) => `<tr>
<td data-label="Group">${html(row.name)}</td>
<td data-label="Cases">${html(row.cases)}</td>
<td data-label="Existing">${html(row.existing)}</td>
<td data-label="Partial">${html(row.partial)}</td>
<td data-label="New">${html(row.new)}</td>
<td data-label="Blocked">${html(row.blocked)}</td>
</tr>`).join("\n");
  return `${heading("test-coverage", "Test coverage")}
<p>${html(coverage.lead)} Counts come from <a href="https://github.com/etaubman/volts/blob/main/testing/review-backlog.csv">${html(coverage.source)}</a> at revision <code>${html(coverage.revision)}</code>.</p>
<div class="tablewrap stack-rows" tabindex="0"><table class="stack-rows-table" id="roadmap-test-coverage"><thead><tr><th scope="col">Group</th><th scope="col">Cases</th><th scope="col">Existing</th><th scope="col">Partial</th><th scope="col">New</th><th scope="col">Blocked</th></tr></thead><tbody>
${rows}
</tbody></table></div>`;
}

function overviewTable(data) {
  const rows = data.enhancements.map((item) => `<tr data-roadmap-track="${html(trackKey(item))}" data-roadmap-status="${html(item.status)}">
<td data-label="Name"><a href="#roadmap/${html(item.id)}">${html(item.name)}</a></td>
<td data-label="What it gives you">${html(item.gives)}</td>
<td data-label="Track">${html(item.track)}</td>
<td data-label="Phases">${html(item.phaseRange)}</td>
<td data-label="Status">${html(item.status)}</td>
<td data-label="PRs">${prLinks(item.prs)}</td>
</tr>`).join("\n");
  return `<div class="tablewrap stack-rows" tabindex="0"><table class="stack-rows-table" id="roadmap-overview"><thead><tr><th scope="col">Name</th><th scope="col">What it gives you</th><th scope="col">Track</th><th scope="col">Phases</th><th scope="col">Status</th><th scope="col">PRs</th></tr></thead><tbody>
${rows}
</tbody></table></div>`;
}

function trackKey(item) {
  if (item.track.startsWith("Desk")) return "desk";
  if (item.track.startsWith("Enhancements")) return "perf";
  return "connect";
}

function phaseTable(phases, id) {
  const rows = phases.map((phase) => `<tr>
<td data-label="Phase">${html(phase.id)}</td>
<td data-label="Work">${html(phase.title)}</td>
<td data-label="Requires">${html(phase.requires.join(" ") || "—")}</td>
<td data-label="Status">${html(phase.status)}</td>
<td data-label="PRs">${prLinks(phase.prs)}</td>
</tr>`).join("\n");
  return `<div class="tablewrap stack-rows" tabindex="0"><table class="stack-rows-table" id="${html(id)}"><thead><tr><th scope="col">Phase</th><th scope="col">Work</th><th scope="col">Requires</th><th scope="col">Status</th><th scope="col">PRs</th></tr></thead><tbody>
${rows}
</tbody></table></div>`;
}

function detailBlock(item) {
  return `${heading(item.id, item.name)}
<dl class="roadmap-detail">
<div><dt>Goal</dt><dd>${html(item.goal)}</dd></div>
<div><dt>How it works</dt><dd>${html(item.how)}</dd></div>
<div><dt>Dependencies</dt><dd>${html(item.depends.join(", ") || "None")}</dd></div>
<div><dt>Opt-in flag</dt><dd><code>${html(item.flag)}</code></dd></div>
<div><dt>Acceptance gates</dt><dd><a href="${html(item.gates.href)}">${html(item.gates.label)}</a></dd></div>
<div><dt>Measured results</dt><dd>${html(resultsText(item.results))}</dd></div>
<div><dt>Status</dt><dd>${html(item.status)}</dd></div>
<div><dt>PRs</dt><dd>${prLinks(item.prs)}</dd></div>
</dl>
${phaseTable(item.phases, `${item.id}-phases`)}`;
}

function diagram(data) {
  const lanes = data.sequence.lanes;
  const width = 920;
  const laneH = 168;
  const height = 36 + lanes.length * laneH;
  const boxW = 200;
  const boxH = 44;
  let body = "";
  lanes.forEach((lane, laneIndex) => {
    const y = 28 + laneIndex * laneH;
    body += `<text x="16" y="${y}" fill="currentColor" font-size="13">${html(lane.title)}</text>`;
    lane.steps.forEach((step, stepIndex) => {
      const x = 16 + (stepIndex % 4) * 224;
      const by = y + 16 + Math.floor(stepIndex / 4) * 64;
      const status = stepStatus(data, step);
      body += `<rect x="${x}" y="${by}" width="${boxW}" height="${boxH}" rx="3" fill="none" stroke="currentColor"/>`;
      body += `<text x="${x + 8}" y="${by + 18}" fill="currentColor" font-size="11">${html(step.label)}</text>`;
      body += `<text x="${x + 8}" y="${by + 34}" fill="currentColor" font-size="11">${html(status)}</text>`;
      if (stepIndex > 0 && stepIndex % 4 !== 0) {
        const prevX = 16 + ((stepIndex - 1) % 4) * 224;
        body += `<path d="M${prevX + boxW} ${by + boxH / 2} H${x}" fill="none" stroke="currentColor"/>`;
      }
    });
  });
  const desc = data.sequence.notes.join(" ");
  const fallback = `<ol class="roadmap-sequence">${data.sequence.notes.map((note) => `<li>${html(note)}</li>`).join("")}</ol>
<ul class="roadmap-lanes">${lanes.map((lane) => `<li><strong>${html(lane.title)}</strong><ol>${lane.steps.map((step) => `<li>${html(step.label)} · ${html(stepStatus(data, step))}</li>`).join("")}</ol></li>`).join("")}</ul>`;
  return `<figure class="roadmap-diagram">
<svg role="img" aria-labelledby="roadmap-diagram-title roadmap-diagram-desc" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}">
<title id="roadmap-diagram-title">Roadmap execution order</title>
<desc id="roadmap-diagram-desc">${html(desc)}</desc>
${body}
</svg>
<figcaption>Desk Performance, VOLTS Connect and Enhancements 05–15 run as separate tracks. The list below is the same order in text.</figcaption>
</figure>
${fallback}`;
}

export function renderRoadmapBody(data) {
  const details = data.enhancements.map(detailBlock).join("\n");
  return `<p class="lead">${html(data.page.lead)}</p>
<p>Status values are Planned, In progress, Blocked, Shipped, behind flag, or Default. A later change updates <a href="data/roadmap.json">website/data/roadmap.json</a>. This page is generated from that file.</p>
${heading("overview", "Overview")}
<form class="roadmap-filters" id="roadmap-filters">
<label for="roadmap-track">Track</label>
<select id="roadmap-track" name="track">
<option value="all">All tracks</option>
<option value="desk">Desk Performance</option>
<option value="perf">Enhancements 05–15</option>
<option value="connect">VOLTS Connect</option>
</select>
<label for="roadmap-status">Status</label>
<select id="roadmap-status" name="status">
<option value="all">All statuses</option>
${data.allowedStatuses.map((status) => `<option value="${html(status)}">${html(status)}</option>`).join("")}
</select>
</form>
<p id="roadmap-filter-status" class="roadmap-filter-status" aria-live="polite">${data.enhancements.length} enhancements</p>
${overviewTable(data)}
${coverageTable(data)}
${heading("sequence", "Execution order")}
${diagram(data)}
${heading("supporting", "Foundation and integration phases")}
${heading("desk-foundation", "Desk Performance P00–P02")}
${phaseTable(data.supporting.deskFoundation, "roadmap-desk-foundation")}
${heading("desk-integration", "Desk Performance P17–P18")}
${phaseTable(data.supporting.deskIntegration, "roadmap-desk-integration")}
${heading("perf-baseline", "Enhancements 05–15 P19–P20")}
${phaseTable(data.supporting.perfBaseline, "roadmap-perf-baseline")}
${heading("perf-integration", "Enhancements 05–15 P54–P56")}
${phaseTable(data.supporting.perfIntegration, "roadmap-perf-integration")}
${heading("details", "Enhancement details")}
${details}`;
}

export function renderRoadmapMarkdown(data) {
  const lines = [
    "# Volts roadmap",
    "",
    "This file is generated from [website/data/roadmap.json](website/data/roadmap.json). Status values are Planned, In progress, Blocked, Shipped, behind flag, or Default. Measured results stay empty until a sourced number is recorded.",
    "",
    "Browse the same roadmap on the [user guide](https://volts.ethantaubman.com/#roadmap).",
    "",
    "## Overview",
    "",
    "| Name | What it gives you | Track | Phases | Status | PRs |",
    "| --- | --- | --- | --- | --- | --- |",
  ];
  for (const item of data.enhancements) {
    const prs = item.prs.length ? item.prs.map((pr) => `[#${pr.number}](${pr.url})`).join(", ") : "—";
    lines.push(`| ${item.name} | ${item.gives} | ${item.track} | ${item.phaseRange} | ${item.status} | ${prs} |`);
  }
  if (data.testCoverage) {
    const coverage = data.testCoverage;
    lines.push("", "## Test coverage", "", coverage.lead, "",
      `Source: [${coverage.source}](${coverage.source}) at revision \`${coverage.revision}\`.`, "",
      "| Group | Cases | Existing | Partial | New | Blocked |",
      "| --- | ---: | ---: | ---: | ---: | ---: |");
    for (const row of coverage.rows) {
      lines.push(`| ${row.name} | ${row.cases} | ${row.existing} | ${row.partial} | ${row.new} | ${row.blocked} |`);
    }
  }
  lines.push("", "## Execution order", "");
  for (const note of data.sequence.notes) lines.push(`- ${note}`);
  lines.push("", "## Related reading", "",
    "- [Changelog](https://volts.ethantaubman.com/#changelog)",
    "- [Performance](https://volts.ethantaubman.com/#performance)",
    "- [Requirements](docs/REQUIREMENTS.md)",
    "");
  return lines.join("\n");
}
