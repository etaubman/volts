import { describe, expect, it, beforeEach, afterEach, vi } from "vitest";
import {
  cycleThemeMode,
  readStoredTheme,
  resolvedTheme,
  setThemeMode,
  themeInitScript,
} from "./theme.js";

describe("theme", () => {
  beforeEach(() => {
    localStorage.clear();
    document.body.className = "theme-dark";
    document.documentElement.removeAttribute("data-theme");
  });

  afterEach(() => {
    document.documentElement.style.removeProperty("color-scheme");
    vi.unstubAllGlobals();
  });

  it("matches the browser theme color to the active canvas", () => {
    const meta = document.createElement("meta");
    meta.name = "theme-color";
    const style = document.createElement("style");
    style.textContent = ".theme-light { --bg: #eef2f6 } .theme-dark { --bg: #080b10 }";
    document.head.append(meta, style);
    try {
      setThemeMode("light");
      expect(meta.content).toBe("#eef2f6");
      expect(document.documentElement.style.colorScheme).toBe("light");
      setThemeMode("dark");
      expect(meta.content).toBe("#080b10");
      expect(document.documentElement.style.colorScheme).toBe("dark");
    } finally {
      meta.remove();
      style.remove();
    }
  });

  it("defaults to system when storage empty", () => {
    expect(readStoredTheme()).toBe("system");
  });

  it("persists light and dark", () => {
    setThemeMode("light");
    expect(readStoredTheme()).toBe("light");
    expect(document.body.classList.contains("theme-light")).toBe(true);
    setThemeMode("dark");
    expect(readStoredTheme()).toBe("dark");
    expect(document.body.classList.contains("theme-dark")).toBe(true);
  });

  it("cycles dark → light → system", () => {
    let mode = setThemeMode("dark");
    mode = cycleThemeMode(mode);
    expect(mode).toBe("light");
    mode = cycleThemeMode(mode);
    expect(mode).toBe("system");
    mode = cycleThemeMode(mode);
    expect(mode).toBe("dark");
  });

  it("resolvedTheme respects system preference", () => {
    vi.stubGlobal(
      "matchMedia",
      vi.fn(() => ({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() })),
    );
    expect(resolvedTheme("system")).toBe("light");
    vi.stubGlobal(
      "matchMedia",
      vi.fn(() => ({ matches: true, addEventListener: vi.fn(), removeEventListener: vi.fn() })),
    );
    expect(resolvedTheme("system")).toBe("dark");
  });

  it("init script references storage key", () => {
    expect(themeInitScript()).toContain("volts-console-theme");
  });
});
