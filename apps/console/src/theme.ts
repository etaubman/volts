export type ThemeMode = "light" | "dark" | "system";

const STORAGE_KEY = "volts-console-theme";

export function systemPrefersDark(): boolean {
  return window.matchMedia("(prefers-color-scheme: dark)").matches;
}

export function readStoredTheme(): ThemeMode {
  const raw = localStorage.getItem(STORAGE_KEY);
  if (raw === "light" || raw === "dark" || raw === "system") {
    return raw;
  }
  return "system";
}

export function resolvedTheme(mode: ThemeMode): "light" | "dark" {
  if (mode === "system") {
    return systemPrefersDark() ? "dark" : "light";
  }
  return mode;
}

/** Keep the browser chrome and native controls in step with the console canvas. */
export function applyResolvedTheme(resolved: "light" | "dark"): void {
  document.body.classList.remove("theme-light", "theme-dark");
  document.body.classList.add(resolved === "light" ? "theme-light" : "theme-dark");
  document.documentElement.dataset.theme = resolved;
  document.documentElement.style.colorScheme = resolved;
  const themeColor = document.querySelector<HTMLMetaElement>('meta[name="theme-color"]');
  if (themeColor) {
    themeColor.content = getComputedStyle(document.body).getPropertyValue("--bg").trim();
  }
}

export function setThemeMode(mode: ThemeMode): ThemeMode {
  localStorage.setItem(STORAGE_KEY, mode);
  applyResolvedTheme(resolvedTheme(mode));
  return mode;
}

export function cycleThemeMode(current: ThemeMode): ThemeMode {
  const order: ThemeMode[] = ["dark", "light", "system"];
  const idx = order.indexOf(current);
  const next = order[(idx + 1) % order.length];
  return setThemeMode(next);
}

export function themeLabel(mode: ThemeMode): string {
  if (mode === "system") {
    return `Auto (${resolvedTheme("system")})`;
  }
  return mode === "dark" ? "Dark" : "Light";
}

/** FOUC guard: call from inline script in index.html before CSS paints. */
export function themeInitScript(): string {
  return `(function(){try{var k='${STORAGE_KEY}';var m=localStorage.getItem(k);var d=m!=='light'&&(m==='dark'||!m&&window.matchMedia('(prefers-color-scheme: dark)').matches);document.documentElement.dataset.theme=d?'dark':'light';document.documentElement.style.colorScheme=d?'dark':'light';}catch(e){}})();`;
}

export function wireSystemThemeListener(onChange: () => void): () => void {
  const mq = window.matchMedia("(prefers-color-scheme: dark)");
  const handler = () => onChange();
  mq.addEventListener("change", handler);
  return () => mq.removeEventListener("change", handler);
}
