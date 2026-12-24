import { describe, expect, it, beforeEach, vi } from "vitest";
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