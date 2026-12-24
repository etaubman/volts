/** Stateful live UI pause toggle (header). */
export function pauseToggleLabel(paused: boolean): string {
  return paused ? "Resume" : "Pause";
}

export function pauseToggleTitle(paused: boolean): string {
  return paused ? "Resume live updates (Space)" : "Pause live updates (Space)";
}

export function applyPauseToggleButton(btn: HTMLButtonElement, paused: boolean): void {
  btn.textContent = pauseToggleLabel(paused);
  btn.title = pauseToggleTitle(paused);
  btn.setAttribute("aria-pressed", paused ? "true" : "false");
  btn.classList.toggle("is-paused", paused);
}