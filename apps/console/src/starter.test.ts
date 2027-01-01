import { expect, it } from "vitest";
import archives from "virtual:volts-starters";
import { wireStarter } from "./starter.js";

it.each(["python", "typescript"] as const)("previews a self-contained %s archive", language => {
  const project = archives[language];
  const tar = atob(project.base64);
  expect(tar.length).toBe(project.bytes);
  expect(tar.length % 512).toBe(0);
  expect(tar).not.toContain("../../clients/");
  expect(tar).not.toContain("VOLTS_WS_URL");
  expect(project.files).toEqual(expect.arrayContaining(["LICENSE", "volts.yaml", "sdk.lock.json", "key.txt"]));
  for (const path of project.files) {
    expect(path).not.toMatch(/(^\/|\.\.|\.env|node_modules)/);
    expect(tar).toContain("volts-" + language + "/" + path);
  }
});

it("never offers an obsolete archive after a different recipe is selected", async () => {
  document.body.innerHTML = `<button id="starter-create"></button>
    <div id="starter-preview"><span id="starter-summary"></span>
    <pre id="starter-files"></pre><a id="starter-download"></a><code id="starter-init"></code></div>`;
  const select = wireStarter();
  const button = document.querySelector<HTMLButtonElement>("#starter-create")!;
  const link = document.querySelector<HTMLAnchorElement>("#starter-download")!;
  select("python", "readings");
  button.click();
  select("java", "publish");
  await new Promise(resolve => setTimeout(resolve, 10));
  expect(button.hidden).toBe(true);
  expect(link.hasAttribute("href")).toBe(false);
  select("typescript", "readings");
  button.click();
  await new Promise(resolve => setTimeout(resolve, 10));
  expect(link.download).toBe("volts-typescript.tar");
  expect(document.querySelector("#starter-files")!.textContent).toContain("test.mts");
  select("typescript", "query");
  expect(link.hasAttribute("href")).toBe(false);
});
