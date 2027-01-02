import { VoltsSession } from "../typescript/dist/index.js";

const session = new VoltsSession({
  url: process.argv[2], hello: { rid: "hello", client: "quickstart" },
});
try {
  await session.open();
  const { offset } = await session.publish("orders", "A", { qty: 1 });
  console.log("Applied at", offset);
} finally {
  session.close();
}
