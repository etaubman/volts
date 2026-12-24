import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");

describe("console shell layout", () => {
  it("loads official VOLTS brand assets and keeps inspector collapsed by default", () => {
    const html = readFileSync(join(root, "index.html"), "utf8");
    expect(html).toContain('class="workspace inspector-closed"');
    expect(html).toContain('class="inspector-drawer closed"');
    expect(html).toContain("volts-brand");
    expect(html).toContain("/fonts/volts-fonts.css");
    expect(html).toContain('/favicon.svg"');
    expect(html).toContain("/site.webmanifest");
    const manifest = JSON.parse(readFileSync(join(root, "public/site.webmanifest"), "utf8"));
    expect(html).toContain(`<title>${manifest.name}</title>`);
    for (const icon of manifest.icons) {
      expect(readFileSync(join(root, "public", icon.src)).length).toBeGreaterThan(0);
    }
  });

  it("ships a license notice for each self-hosted typeface", () => {
    const fonts = join(root, "public/fonts");
    const css = readFileSync(join(fonts, "volts-fonts.css"), "utf8");
    const families = new Set([...css.matchAll(/font-family:\s*["']([^"']+)["']/g)].map((m) => m[1]));
    expect(families.size).toBeGreaterThan(0);
    for (const family of families) {
      const slug = family.toLowerCase().replaceAll(" ", "-");
      const notice = readFileSync(join(fonts, `OFL-${slug}.txt`), "utf8");
      expect(notice).toContain(family);
      expect(notice).toContain("SIL Open Font License");
    }
  });

  it("uses a dedicated topbar row so main content cannot overlap the header", () => {
    const css = readFileSync(join(root, "src/style.css"), "utf8");
    expect(css).toMatch(/\.shell-main\s*\{[^}]*grid-template-rows:\s*var\(--topbar-h\)\s+minmax\(0,\s*1fr\)/s);
    expect(css).toMatch(/\.topbar\s*\{[^}]*z-index:\s*20/s);
    expect(css).toMatch(/\.workspace\s*\{[^}]*grid-row:\s*2/s);
    expect(css).toMatch(/\.topbar\s*\{[^}]*max-height:\s*var\(--topbar-h\)/s);
  });

  it("fills secondary dense panels to the viewport with docked metrics raw JSON", () => {
    const css = readFileSync(join(root, "src/style.css"), "utf8");
    expect(css).toContain(".panel-stack-fill");
    expect(css).toContain(".panel-fill");
    const html = readFileSync(join(root, "index.html"), "utf8");
    expect(html).toContain('id="panel-metrics"');
    expect(html).toContain("panel-stack-fill");
    expect(html).toContain('class="metrics-table-wrap dense-scroll panel-fill"');
  });

  it("sizes overview topic columns to prevent Drops header clipping", () => {
    const css = readFileSync(join(root, "src/style.css"), "utf8");
    expect(css).toContain(".overview-topics-table");
    expect(css).toContain("table-layout: fixed");
    const html = readFileSync(join(root, "index.html"), "utf8");
    expect(html).toContain("overview-topics-table");
    expect(html).toContain('<col class="col-sow"');
    expect(css).toContain(".col-sow");
  });
});
