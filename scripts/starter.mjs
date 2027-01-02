// A single generator backs the console download and the local init command.
import { readFileSync, mkdirSync, writeFileSync, lstatSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";

const root = fileURLToPath(new URL("../", import.meta.url));
const read = file => {
  const path = join(root, file);
  if (!lstatSync(path).isFile()) throw new Error("Expected a regular file: " + file);
  return readFileSync(path, "utf8").replaceAll("\r\n", "\n");
};
const stringify = value => JSON.stringify(value, null, 2) + "\n";
const digest = data => createHash("sha256").update(data).digest("hex");

export function project(language) {
  if (!["typescript", "python"].includes(language)) throw new Error("Choose python or typescript");
  const py = language === "python";
  const sdk = "clients/" + language;
  const files = {
    LICENSE: read("LICENSE"),
    "volts.yaml": stringify({ environment: "development", topic: "events", storage: "ephemeral" }),
    "key.txt": "reading-01\n",
  };
  const sample = read("examples/" + language + (py ? "/readings.py" : "/readings.mts"));
  let version;
  if (py) {
    version = read(sdk + "/pyproject.toml").match(/^version = "([^"]+)"/m)[1];
    for (const name of ["__init__.py", "dx.py", "jobs.py", "session.py", "py.typed"]) {
      files["volts_client/" + name] = read(sdk + "/volts_client/" + name);
    }
    files["volts_client/LICENSE"] = read(sdk + "/LICENSE");
    files["requirements.lock"] = "websockets==16.0\n";
    files["test.py"] = sample
      .replace("import os\nfrom uuid import uuid4", "import json\nimport re\nimport subprocess\nfrom pathlib import Path")
      .replace(/async def main[\s\S]*?    sid =/, `async def main(url, token):
    key = Path("key.txt").read_text().strip()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", key):
        raise ValueError("Use letters, digits, dash or underscore in key.txt")
    sid =`)
      .replace("VoltsSession(url)", "VoltsSession(url, token=token)")
      .replaceAll('"sensors"', '"events"')
      .replace("    asyncio.run(main())", `    with subprocess.Popen(["volts", "dev", "--stop-on-input"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as fixture:
        try:
            source = json.loads(fixture.stdout.readline())
            if not re.fullmatch(r"ws://127[.]0[.]0[.]1:[0-9]+/v1/ws", source["endpoint"]):
                raise RuntimeError("Expected a disposable local broker")
            token = Path(source["tokenFile"]).read_text().strip()
            asyncio.run(main(source["endpoint"], token))
        finally:
            fixture.stdin.close()
            fixture.wait(timeout=15)`);
  } else {
    const pkg = JSON.parse(read(sdk + "/package.json"));
    version = pkg.version;
    files["sdk/package.json"] = stringify({ name: pkg.name, version, type: "module", private: true, license: "MIT" });
    files["sdk/LICENSE"] = read(sdk + "/LICENSE");
    // Follow only relative imports in the built public entry point. Never copy
    // the checkout, a dependency tree, test outputs or environment files.
    const modules = new Set(["index"]);
    for (const module of modules) {
      for (const suffix of [".js", ".d.ts"]) {
        const name = module + suffix;
        const source = read(sdk + "/dist/" + name);
        files["sdk/" + name] = source;
        for (const match of source.matchAll(/["']\.\/([a-z0-9_]+)\.js["']/g)) modules.add(match[1]);
      }
    }
    files["package.json"] = stringify({ name: "reading-starter", private: true, type: "module",
      engines: { node: ">=22.12" }, scripts: { test: "node --experimental-strip-types test.mts" } });
    files["test.mts"] = sample
      .replace('import { randomUUID } from "node:crypto";', `import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { once } from "node:events";`)
      .replaceAll("../../clients/typescript/dist/index.js", "./sdk/index.js")
      .replace(/const session =[\s\S]*?const sid =/, `const key = readFileSync("key.txt", "utf8").trim();
assert.match(key, /^[a-zA-Z0-9_-]{1,64}$/);
async function verify(url: string, token: string) {
const session = new VoltsSession({ url, hello: { rid: "hello", client: "starter", token } });
const sid =`)
      .replace('"sensors"', '"events"')
      .replace(/async function verify[^]*$/, body => body.trim().split("\n").map((line, i) => i && line ? "  " + line : line).join("\n"))
      + `
}

const fixture = spawn("volts", ["dev", "--stop-on-input"], { stdio: ["pipe", "pipe", "inherit"] });
const closed = once(fixture, "close");
try {
  const lines = createInterface({ input: fixture.stdout });
  const { value } = await lines[Symbol.asyncIterator]().next();
  const source = JSON.parse(value);
  assert.match(source.endpoint, /^ws:\\/\\/127[.]0[.]0[.]1:[0-9]+\\/v1\\/ws$/);
  await verify(source.endpoint, readFileSync(source.tokenFile, "utf8").trim());
} finally {
  fixture.stdin.end();
  assert.equal((await closed)[0], 0);
}
`;
  }
  const program = files[py ? "test.py" : "test.mts"];
  if (/VOLTS_WS_URL|\.\.\/|sensors/.test(program) || !program.includes("tokenFile")) {
    throw new Error("Recipe changed. Review fixture adaptation.");
  }
  const test = py ? "python test.py" : "npm test";
  files["README.md"] = `# Reading starter

Use ${py ? "Python 3.11+ and pip" : "Node.js 24 and npm"}. The local ${language} SDK ${version} is included.
Put the matching volts and volts-broker executables side by side on PATH.
Run from this directory. The test launches volts dev with the local volts.yaml,
uses its temporary credentials and stops the fixture on exit. No user endpoint is read.

${py ? "In a fresh virtual environment run python -m pip install -r requirements.lock.\n" : "No package download is needed.\n"}
Run ${test}. Expect a snapshot for reading-01 with value 0 followed by a live
update to 25 and its acknowledgement. Change key.txt and repeat the test.
`;
  files["sdk.lock.json"] = stringify({ language, version, sha256: Object.fromEntries(
    Object.entries(files).filter(([path]) => path.startsWith(py ? "volts_client/" : "sdk/"))
      .map(([path, data]) => [path, digest(data)])) });
  return files;
}

// Deterministic ustar with regular files only, fixed metadata and an enclosing directory.
export function archive(language) {
  const files = project(language);
  const blocks = [];
  for (const [name, text] of Object.entries(files)) {
    const header = Buffer.alloc(512);
    const body = Buffer.from(text);
    const path = "volts-" + language + "/" + name;
    if (!/^[a-zA-Z0-9_.\/-]{1,99}$/.test(path) || path.includes("..")) throw new Error("Invalid path");
    header.write(path);
    for (const [offset, length, value] of [[100,8,420],[108,8,0],[116,8,0],[124,12,body.length],[136,12,0]]) {
      header.write(value.toString(8).padStart(length - 1, "0"), offset);
    }
    header.fill(32, 148, 156);
    header.write("0", 156);
    header.write("ustar\0" + "00", 257);
    const sum = header.reduce((a, b) => a + b, 0);
    header.write(sum.toString(8).padStart(6, "0") + "\0 ", 148);
    blocks.push(header, body, Buffer.alloc((512 - body.length % 512) % 512));
  }
  const tar = Buffer.concat([...blocks, Buffer.alloc(1024)]);
  return { files: Object.keys(files), bytes: tar.length, sha256: digest(tar), base64: tar.toString("base64") };
}

export function init(language, destination, write) {
  const files = project(language);
  if (write) {
    mkdirSync(destination);
    for (const [name, data] of Object.entries(files)) {
      const path = join(destination, name);
      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, data, { flag: "wx" });
    }
  }
  return Object.keys(files);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [action, language, directory, flag, ...extra] = process.argv.slice(2);
  if (action !== "init" || !directory || (flag && flag !== "--write") || extra.length)
    throw new Error("Usage: node scripts/starter.mjs init python|typescript DIRECTORY [--write]");
  console.log(init(language, directory, flag === "--write").join("\n"));
  console.log(flag ? "Created starter." : "Preview only. Add --write to create a new directory.");
}
