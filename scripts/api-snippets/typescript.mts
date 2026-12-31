import { Query, Topic, VoltsSession } from "../../clients/typescript/dist/index.js";

export async function snippets(session: VoltsSession, topic: Topic<Record<string, unknown>>) {
  await session.open();
  await session.publish("sensors", "S-1048", { status: "ONLINE", value: "0" });
  await session.subscribe("online", "sensors", "/status = 'ONLINE'");
  await session.unsubscribe("online", 1);
  const query: Query<Record<string, unknown>> = topic.query();
  query.orderBy("value", "desc").limit(20);
  await topic.get("S-1048");
}
