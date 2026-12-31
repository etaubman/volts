// Language-aware public inventories. Names keep module and owner so two
// methods called get on different types both survive.

const TS_SKIP = new Set(["constructor", "if", "for", "while", "switch", "catch", "function"]);

function matchingBrace(source, openAt) {
  let depth = 0;
  for (let i = openAt; i < source.length; i++) {
    const ch = source[i];
    if (ch === "{") depth += 1;
    else if (ch === "}") {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return source.length - 1;
}

function methodSignature(source, start) {
  const slice = source.slice(start, start + 400);
  const end = slice.search(/\{|;/);
  return slice.slice(0, end < 0 ? slice.length : end).replace(/\s+/g, " ").trim();
}

export function tsInventory(source, file) {
  const items = [];
  for (const m of source.matchAll(/^export (?:async )?(class|function|const|type|interface) ([A-Za-z0-9_]+)/gm)) {
    const kind = m[1];
    const name = m[2];
    if (kind === "class") {
      items.push({
        id: `typescript.${name}`,
        kind: "sdk-type",
        name,
        owner: name,
        language: "typescript",
        file,
        signature: `class ${name}`,
      });
      const open = source.indexOf("{", m.index);
      const close = matchingBrace(source, open);
      const body = source.slice(open + 1, close);
      const methodRe = /(?:^|\n)  (private |public |protected )?(?:async |readonly |static |get |set )*(?:async )?\*?([A-Za-z_][A-Za-z0-9_]*)(?:<[^>]+>)?\(/g;
      for (const method of body.matchAll(methodRe)) {
        const member = method[2];
        if (method[1] === "private " || TS_SKIP.has(member) || member.startsWith("_")) continue;
        const abs = open + 1 + method.index + method[0].indexOf(member);
        const signature = methodSignature(source, abs);
        items.push({
          id: `typescript.${name}.${member}`,
          kind: "sdk-method",
          name: member,
          owner: name,
          language: "typescript",
          file,
          signature: `${name}.${signature}`,
        });
      }
    } else if (kind === "function") {
      items.push({
        id: `typescript.fn.${name}`,
        kind: "sdk-export",
        name,
        owner: null,
        language: "typescript",
        file,
        signature: methodSignature(source, m.index + m[0].indexOf(name)),
      });
    } else {
      items.push({
        id: `typescript.${name}`,
        kind: "sdk-export",
        name,
        owner: null,
        language: "typescript",
        file,
        signature: `${kind} ${name}`,
      });
    }
  }
  return items;
}

export function pythonInventory(source, file) {
  const items = [];
  let owner = null;
  for (const line of source.split("\n")) {
    const cls = line.match(/^class ([A-Za-z0-9_]+)/);
    if (cls) {
      owner = cls[1];
      if (!owner.startsWith("_")) {
        items.push({
          id: `python.class.${owner}`,
          kind: "sdk-type",
          name: owner,
          owner,
          language: "python",
          file,
          signature: `class ${owner}`,
        });
      }
      continue;
    }
    const method = line.match(/^    (?:async )?def ([A-Za-z0-9_]+)\((.*)\)/);
    if (method && owner && !owner.startsWith("_") && !method[1].startsWith("_")) {
      items.push({
        id: `python.${owner}.${method[1]}`,
        kind: "sdk-method",
        name: method[1],
        owner,
        language: "python",
        file,
        signature: `${owner}.${method[1]}(${method[2]})`,
      });
      continue;
    }
    const fn = line.match(/^def ([A-Za-z0-9_]+)\((.*)\)/);
    if (fn && !fn[1].startsWith("_")) {
      items.push({
        id: `python.fn.${fn[1]}`,
        kind: "sdk-method",
        name: fn[1],
        owner: null,
        language: "python",
        file,
        signature: `${fn[1]}(${fn[2]})`,
      });
    }
  }
  return items;
}

export function rustInventory(source, language, file) {
  const items = [];
  let owner = null;
  const lines = source.split("\n");
  for (let i = 0; i < lines.length; i++) {
    const impl = lines[i].match(/^impl(?:<[^>]+>)?\s+(?:[A-Za-z0-9_]+(?:<[^>]+>)?\s+for\s+)?([A-Za-z0-9_]+)/);
    if (impl) owner = impl[1];
    if (lines[i] === "}") owner = null;
    if (/^\s*pub (?:async )?fn /.test(lines[i])) {
      let text = lines[i].trim();
      while (!text.includes("{") && !text.includes(";") && i + 1 < lines.length) {
        i += 1;
        text += " " + lines[i].trim();
      }
      const fn = text.match(/^pub (?:async )?fn ([A-Za-z0-9_]+)\s*(?:<[^>]*>)?\s*\((.*)\)/);
      if (!fn) continue;
      const name = fn[1];
      const idOwner = owner ?? "crate";
      items.push({
        id: `${language}.${idOwner}.${name}`,
        kind: "sdk-method",
        name,
        owner: owner,
        language,
        file,
        signature: owner ? `${owner}::${name}(${fn[2].replace(/\s+/g, " ")})` : `${name}(${fn[2].replace(/\s+/g, " ")})`,
      });
    }
    const ty = lines[i].match(/^\s*pub (struct|enum) ([A-Za-z0-9_]+)/);
    if (ty) {
      items.push({
        id: `${language}.${ty[1]}.${ty[2]}`,
        kind: "sdk-type",
        name: ty[2],
        owner: ty[2],
        language,
        file,
        signature: `${ty[1]} ${ty[2]}`,
      });
    }
  }
  return items;
}

export function goInventory(source, file) {
  const items = [];
  for (const m of source.matchAll(/^func (?:\(([^)]+)\) )?([A-Z][A-Za-z0-9_]*)\(/gm)) {
    const recv = m[1] ? m[1].replace(/\*/g, "").split(/\s+/).pop().replace(/\[.*$/, "") : null;
    const name = m[2];
    if (name === "valid" || name === "parse" || name === "lookup" || name === "fields") continue;
    items.push({
      id: recv ? `go.${recv}.${name}` : `go.${name}`,
      kind: "sdk-method",
      name,
      owner: recv,
      language: "go",
      file,
      signature: recv ? `${recv}.${name}` : name,
    });
  }
  return items;
}
