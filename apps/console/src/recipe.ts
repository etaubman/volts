import { wireStarter } from "./starter.js";
import catalog from "../../../examples/catalog.json";

type Recipe = { id: string; title: string; check: string };
type Language = { id: string; label: string; tools: string; recipes: Recipe[] };

export const languages: Language[] = catalog;

export function recipeCommand(language: string, task: string): string {
  const entry = languages.find(item => item.id === language);
  if (!entry?.recipes.some(recipe => recipe.id === task) ||
      !/^[a-z]+$/.test(language) || !/^[a-z][a-z0-9-]*$/.test(task)) {
    throw new Error("Unknown recipe");
  }
  return `./examples/run --check --json ${language} ${task}`;
}

export function readReport(raw: string, language: string, task: string): string {
  if (!raw.trim()) return "Waiting for a local report.";
  if (raw.length > 16384) return "Report is too large.";
  try {
    const report = JSON.parse(raw);
    if (report.language !== language || report.recipe !== task) return "Report is for a different recipe.";
    if (report.version !== 1 || !Number.isInteger(report.exit) || report.exit < 0 || report.exit > 255 ||
        (report.exit === 0) !== (report.phase === "ready") ||
        !["phase", "requirements", "network", "clientCache", "cargoCache", "remedy"].every(
          field => typeof report[field] === "string" && report[field].length > 0 && report[field].length <= 300) ||
        !Array.isArray(report.probes) || report.probes.length > 16 ||
        report.probes.some((probe: { name: string; ms: number; exit: number }) =>
          typeof probe.name !== "string" || !Number.isInteger(probe.ms) || probe.ms < 0 ||
          !Number.isInteger(probe.exit) || (report.exit === 0 && probe.exit !== 0)) ||
        (report.exit === 0 && !report.probes.some((probe: { name: string }) => probe.name === "cargo"))) {
      throw new Error();
    }
    return [
      report.exit ? `Stopped at ${report.phase} · exit ${report.exit}` : "Prerequisites look available · recipe unverified",
      report.remedy,
      report.requirements,
      `Cargo cache ${report.cargoCache} · client ${report.clientCache}`,
      report.network,
      report.probes.map((probe: { name: string; ms: number }) => `${probe.name} ${probe.ms} ms`).join(" · "),
    ].join("\n");
  } catch {
    return "Paste the complete version 1 JSON report.";
  }
}

export function wireRecipes(): void {
  const language = document.querySelector<HTMLSelectElement>("#recipe-language")!;
  const task = document.querySelector<HTMLSelectElement>("#recipe-task")!;
  const info = document.getElementById("recipe-info")!;
  const command = document.querySelector<HTMLTextAreaElement>("#recipe-command")!;
  const copy = document.getElementById("recipe-copy")!;
  const report = document.querySelector<HTMLTextAreaElement>("#recipe-report")!;
  const result = document.getElementById("recipe-result")!;

  const starter = wireStarter();

  function option(id: string, label: string): HTMLOptionElement {
    const item = document.createElement("option");
    item.value = id;
    item.textContent = label;
    return item;
  }

  function selectTask(): void {
    const entry = languages.find(item => item.id === language.value)!;
    const recipe = entry.recipes.find(item => item.id === task.value)!;
    starter(entry.id, recipe.id);
    info.textContent = entry.tools + " " + recipe.check;
    command.value = recipeCommand(entry.id, recipe.id);
    copy.textContent = "Copy check";
    report.value = "";
    result.textContent = readReport("", entry.id, recipe.id);
  }

  function selectLanguage(): void {
    const entry = languages.find(item => item.id === language.value)!;
    task.replaceChildren(...entry.recipes.map(recipe => option(recipe.id, recipe.title)));
    task.value = entry.recipes[0].id;
    selectTask();
  }

  language.replaceChildren(...languages.map(entry => option(entry.id, entry.label)));
  language.value = "python";
  selectLanguage();
  language.addEventListener("change", selectLanguage);
  task.addEventListener("change", selectTask);
  report.addEventListener("input", () => {
    result.textContent = readReport(report.value, language.value, task.value);
  });
  copy.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(command.value);
      copy.textContent = "Copied";
    } catch {
      command.select();
      copy.textContent = "Copy manually";
    }
  });
}
