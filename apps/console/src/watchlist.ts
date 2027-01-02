export type Scope = { base: string; symbols: string; where: string };

// v1 has fixed predicates. Build one candidate expression and let the normal
// subscription owner compare complete observations and retire the old epoch.
export function scope(base: string, input: string): Scope {
  const names = input.trim() ? input.trim().split(/[\s,]+/u) : [];
  if (names.length > 256) throw new Error("Use up to 256 symbols");
  const seen = new Set<string>();
  for (const name of names) {
    if (!/^[a-zA-Z0-9._:/-]+$/.test(name)) throw new Error("Use letters, digits or . _ : / - in symbols");
    if (seen.has(name)) throw new Error("Duplicate symbol · " + name);
    seen.add(name);
  }
  const clause = "/symbol IN (" + names.map(name => "'" + name + "'").join(", ") + ")";
  const where = !names.length ? base : (base.trim() ? "(" + base + ") AND " : "") + clause;
  if (new TextEncoder().encode(where).length > 4096) throw new Error("Combined filter exceeds 4096 bytes");
  return { base, symbols: names.join(", "), where };
}
