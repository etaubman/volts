import { createInterface } from "node:readline";
import { VoltsSession, VoltsError } from "../typescript/dist/index.js";

const [, , url, token] = process.argv;
const session = new VoltsSession({ url, hello: {
  client: "sdk-suite", rid: "hello", token: token || undefined,
  capabilities: ["dx_extensions_v1", "dx_read_v1", "dx_changefeed_v1"],
}});
const inbox = [];
const output = frame => console.log(JSON.stringify(frame));
try {
  output(await session.open());
  session.onData(frame => inbox.push(frame));
  for await (const line of createInterface({ input: process.stdin })) {
    if (line) await session.send(JSON.parse(line));
    if (!inbox.length) await session.waitFor(() => true);
    output(inbox.shift());
  }
} catch (error) {
  if (!(error instanceof VoltsError)) throw error;
  output(error.frame);
} finally {
  session.close();
}
