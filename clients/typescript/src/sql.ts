/** Restricted, local SQL syntax for application plans. SQL text never goes on the socket. */
import { Query, type Topic, type Params, type Plan, type Expr } from "./dx.js";

const operators = new Map<string, "eq" | "ne" | "lt" | "lte" | "gt" | "gte">([
  ["=", "eq"], ["<>", "ne"], ["!=", "ne"], ["<", "lt"],
  ["<=", "lte"], [">", "gt"], [">=", "gte"],
] as const);

function requireName(word: string | undefined): string {
  if (!word || !/^[a-zA-Z_][a-zA-Z0-9_]{0,127}$/.test(word)) {
    throw new Error("Expected an identifier");
  }
  return word;
}
function tokenize(statement: string) {
  if (typeof statement !== "string" || !statement.length || statement.length > 8192) {
    throw new RangeError("SQL length exceeded");
  }
  const tokens: string[] = [];
  const lexer = /\s+|[A-Za-z_][A-Za-z_0-9]*|:[a-zA-Z_][A-Za-z_0-9]*|[0-9]+|<>|!=|>=|<=|[.*(),=<>]/y;
  let at = 0;
  while (at < statement.length) {
    const token = lexer.exec(statement);
    if (!token || tokens.length >= 512) throw new SyntaxError("Invalid SQL near character " + at);
    at = lexer.lastIndex;
    if (token[0].trim()) tokens.push(token[0]);
  }
  return tokens;
}

/** Bind one declared topic, an explicit field allowlist and typed named arguments.
 * The server independently validates the resulting ordinary application plan.
 */
export function sql<T>(topic: Topic<T>, statement: string,
    fields: readonly (keyof T & string)[], params: Params = {}) {
  const words = tokenize(statement);
  const permitted = new Set<string>(fields);
  if (!fields.length || permitted.size !== fields.length || fields.length > 128) {
    throw new Error("Expected distinct authorized fields");
  }
  for (const name of fields) requireName(name);
  const referenced = new Set<string>();
  const plan: Plan = {};
  let i = 0;
  let nodes = 0;
  const eat = (word: string) => {
    if (words[i]?.toUpperCase() !== word) return false;
    i++;
    return true;
  };
  const expect = (word: string) => {
    if (!eat(word)) throw new SyntaxError("Expected " + word);
  };
  const column = () => {
    const name = requireName(words[i++]);
    if (!permitted.has(name)) throw new Error("Unknown or restricted column");
    return "/" + name;
  };
  type Clause = Extract<Expr, { op: "and" | "or" }>["args"][number];
  function expression(depth: number, or: boolean): Clause {
    const part = () => or ? expression(depth, false) : atom(depth);
    const args = [part()];
    while (eat(or ? "OR" : "AND")) args.push(part());
    return args.length === 1 ? args[0] : { op: or ? "or" : "and", args };
  }
  function atom(depth: number): Clause {
    if (++nodes > 64 || depth > 10) throw new RangeError("Expression too deep");
    if (eat("NOT")) return {op:"not",arg:atom(depth+1)};
    if (eat("(")) {
      const inside = expression(depth+1,true);
      expect(")");
      return inside;
    }
    const field = column();
    if (eat("IS")) {
      const invert = eat("NOT");
      let test: Clause;
      if (eat("NULL")) test = {op:"is_null",field};
      else { expect("MISSING"); test = {op:"is_missing",field}; }
      return invert ? {op:"not",arg:test} : test;
    }
    const op = operators.get(words[i++]);
    if (!op || !words[i]?.startsWith(":")) throw new SyntaxError("Expected comparison with :name");
    const param = requireName(words[i++].slice(1));
    if (param.length > 64 || !Object.hasOwn(params,param)) throw new Error("Missing parameter");
    referenced.add(param);
    return {op,field,param};
  }
  expect("SELECT");
  const all = eat("*");
  plan.select = all ? fields.map(f=>"/"+f) : [column()];
  if (!all) while (eat(",")) plan.select.push(column());
  if (new Set(plan.select).size !== plan.select.length) throw new Error("Duplicate select field");
  expect("FROM");
  let source = requireName(words[i++]);
  while (eat(".")) source += "." + requireName(words[i++]);
  if (source !== topic.name) throw new Error("SQL source does not match the topic");
  if (eat("WHERE")) plan.filter = {v:1,...expression(0,true)};
  if (eat("ORDER")) {
    expect("BY");
    plan.sort = [];
    do {
      if (plan.sort.length === 4) throw new RangeError("Too many sort columns");
      const field=column();
      let dir: "desc" | "asc" = "asc";
      if (eat("DESC")) dir = "desc";
      else eat("ASC");
      plan.sort.push({field,dir});
    } while (eat(","));
  }
  if (eat("LIMIT")) {
    const raw = words[i++];
    if (!/^[1-9][0-9]{0,5}$/.test(raw) || Number(raw)>100000) throw new RangeError("Invalid LIMIT");
    plan.limit=Number(raw);
  }
  if (i!==words.length) throw new SyntaxError("Unexpected SQL suffix");
  if (referenced.size !== Object.keys(params).length || referenced.size>32) throw new Error("Unused or excess parameters");
  // Projection removes data required by some whole-document decoders.
  return new Query(topic.client.topic<Partial<T>>(topic.name),plan,{...params});
}
