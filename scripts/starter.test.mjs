import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, existsSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { init, archive } from "./starter.mjs";

for (const language of ["typescript", "python"]) {
  test(language + " preview, write, collision and reproducibility", t => {
    const dir = mkdtempSync(join(tmpdir(), "volts-starter-test-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const destination = join(dir, "new");
    const preview = init(language, destination, false);
    assert.equal(existsSync(destination), false);
    assert.deepEqual(init(language, destination, true), preview);
    assert.throws(() => init(language, destination, true), { code: "EEXIST" });
    assert.equal(readFileSync(join(destination, "key.txt"), "utf8"), "reading-01\n");
    assert.deepEqual(archive(language), archive(language));
  });
}
test("rejects unknown templates", () => assert.throws(() => archive("../")));
