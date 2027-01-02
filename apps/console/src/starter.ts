export function wireStarter(): (language: string, recipe: string) => void {
  const button = document.querySelector<HTMLButtonElement>("#starter-create")!;
  const preview = document.getElementById("starter-preview")!;
  const summary = document.getElementById("starter-summary")!;
  const files = document.getElementById("starter-files")!;
  const download = document.querySelector<HTMLAnchorElement>("#starter-download")!;
  const init = document.getElementById("starter-init")!;
  let selected = "";
  let revision = 0;

  button.addEventListener("click", async () => {
    if (selected !== "typescript" && selected !== "python") return;
    const current = ++revision;
    const language = selected;
    try {
      const archive = (await import("virtual:volts-starters")).default[language];
      if (current !== revision) return;
      summary.textContent = `${language} · ${archive.files.length} files · ${archive.bytes.toLocaleString()} bytes`;
      files.textContent = archive.files.join("\n") + "\nSHA-256 " + archive.sha256;
      init.textContent = `node scripts/starter.mjs init ${language} my-reading`;
      download.href = "data:application/x-tar;base64," + archive.base64;
      download.download = `volts-${language}.tar`;
      preview.hidden = false;
      download.focus();
    } catch {
      if (current === revision) button.textContent = "Unavailable · retry";
    }
  });

  return (language, recipe) => {
    revision++;
    selected = recipe === "readings" ? language : "";
    button.hidden = selected !== "typescript" && selected !== "python";
    button.textContent = "Create starter";
    preview.hidden = true;
    download.removeAttribute("href");
  };
}
