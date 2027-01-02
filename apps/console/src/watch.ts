export type WatchMode = "snapshot" | "follow" | "resume";

function quote(value: string): string {
  if (/[\x00-\x1f\x7f]/.test(value)) throw new Error("Unsupported control character");
  return "'" + value.replaceAll("'", "'\\''") + "'";
}

export function watchCommand(endpoint: string, topic: string, filter: string, mode: WatchMode): string {
  const url = new URL(endpoint);
  if (url.username || url.password || url.search || url.hash ||
      !["ws:", "wss:"].includes(url.protocol) || !topic || topic.startsWith("-") ||
      (url.protocol === "ws:" && !["localhost", "[::1]", "127.0.0.1"].includes(url.hostname))) {
    throw new Error("Use a credential-free WSS endpoint or loopback WS");
  }
  const args = ["volts", "--endpoint", quote(url.href), "--format jsonl", "--deadline-ms 300000",
    "watch", quote(topic), "--stream", mode === "snapshot" ? "--snapshot-only" : "--follow"];
  if (filter) args.push("--where", quote(filter));
  if (mode === "resume") args.push("--resume processed.json");
  return args.join(" ");
}

export function wireWatch(): (endpoint: string, topic: string, filter: string) => void {
  const mode = document.querySelector<HTMLSelectElement>("#watch-mode")!;
  const command = document.querySelector<HTMLTextAreaElement>("#watch-command")!;
  const copy = document.querySelector<HTMLButtonElement>("#watch-copy")!;
  const note = document.getElementById("watch-note")!;
  let update = () => {};
  mode.addEventListener("change", () => update());
  copy.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(command.value);
      copy.textContent = "Copied";
    } catch {
      command.select();
      copy.textContent = "Copy manually";
    }
  });
  return (endpoint, topic, filter) => {
    update = () => {
      copy.textContent = "Copy command";
      copy.disabled = true;
      command.value = "";
      note.textContent = "";
      if (!endpoint) {
        note.textContent = "Waiting for an accepted live source.";
        return;
      }
      try {
        command.value = watchCommand(endpoint, topic, filter, mode.value as WatchMode);
        note.textContent = mode.value === "resume"
          ? "Supply processed.json for this source and filter. Use only a downstream-confirmed position."
          : "New session · uses VOLTS_TOKEN if set · 5 minute deadline. Check the exit code.";
        copy.disabled = false;
      } catch {
        note.textContent = "Choose a credential-free WSS or loopback WS source and a valid topic.";
      }
    };
    update();
  };
}
