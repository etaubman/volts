import { describe, expect, it, beforeEach } from "vitest";
import {
  applyPauseToggleButton,
  pauseToggleLabel,
  pauseToggleTitle,
} from "./pause_toggle.js";

describe("header pause toggle", () => {
  let btn: HTMLButtonElement;

  beforeEach(() => {
    btn = document.createElement("button");
  });

  it("labels reflect paused state", () => {
    expect(pauseToggleLabel(false)).toBe("Pause");
    expect(pauseToggleLabel(true)).toBe("Resume");
    expect(pauseToggleTitle(true)).toContain("Resume");
  });

  it("applyPauseToggleButton sets aria-pressed", () => {
    applyPauseToggleButton(btn, true);
    expect(btn.getAttribute("aria-pressed")).toBe("true");
    expect(btn.classList.contains("is-paused")).toBe(true);
    applyPauseToggleButton(btn, false);
    expect(btn.getAttribute("aria-pressed")).toBe("false");
  });
});