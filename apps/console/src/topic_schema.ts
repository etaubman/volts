import { VoltsSession, type WireMessage } from "@volts/client";

export function describeSchema(topic: string, frame: WireMessage, proposed?: string): string {
  if (frame.op === "ERROR") return "Request refused · " + (frame.code ?? "unknown");
  if (frame.op !== "TOPIC_DESCRIPTION" || frame.topic !== topic) return "Unexpected topic description";
  const cut = frame.cut as { offset?: unknown } | undefined;
  if (typeof cut?.offset !== "string" || !/^[0-9]+$/.test(cut.offset)) return "Missing observation position";
  const at = `${topic} · generation ${frame.generation ?? "unknown"} · observed at ${cut.offset}`;
  if (frame.schemaId == null && frame.schemaHash == null && frame.schemaVersion == null) {
    return at + "\nNo declared schema";
  }
  if (typeof frame.schemaId !== "string" || typeof frame.schemaVersion !== "string" ||
      typeof frame.schemaHash !== "string" || !/^[a-f0-9]{64}$/.test(frame.schemaHash)) {
    return "Incomplete schema identity";
  }
  const lines = [at, `${frame.schemaId} · v${frame.schemaVersion} · key ${frame.keyField ?? "unknown"} · ${frame.mode}`,
    frame.schemaHash];
  if (proposed) lines.push(proposed === frame.schemaHash ? "Proposed fingerprint matches" : "Proposed fingerprint differs");
  return lines.join("\n");
}

export function wireTopicSchema() {
  const button = document.querySelector<HTMLButtonElement>("#schema-inspect")!;
  const result = document.getElementById("schema-observed")!;
  let reader: VoltsSession | undefined;
  let source = "";
  let topic = "";
  let observation: WireMessage | undefined;
  let proposed: string | undefined;

  button.addEventListener("click", async () => {
    if (!source) return;
    reader?.close();
    const current = reader = new VoltsSession({
      url: source,
      hello: { rid: "schema-open", client: "console-schema", capabilities: ["dx_extensions_v1", "dx_read_v1"] },
    });
    observation = undefined;
    result.textContent = "Reading " + topic + "…";
    try {
      const welcome = await current.open();
      if (reader !== current) return;
      const extensions = welcome.extensions as { dx_read_v1?: { version?: number } } | undefined;
      if (extensions?.dx_read_v1?.version !== 1) {
        result.textContent = "Topic descriptions unavailable on this endpoint";
        return;
      }
      const frame = await current.send({ op: "DESCRIBE_TOPIC", rid: "schema-read", topic });
      if (reader !== current) return;
      observation = frame;
      result.textContent = describeSchema(topic, frame, proposed);
    } catch {
      if (reader === current) result.textContent = "Description unavailable · check access and connection";
    } finally {
      if (reader === current) reader = undefined;
      current.close();
    }
  });

  return {
    context(endpoint: string, name: string) {
      if (source === endpoint && topic === name) return;
      source = endpoint;
      topic = name;
      reader?.close();
      reader = undefined;
      observation = undefined;
      button.disabled = !endpoint;
      result.textContent = endpoint ? "Inspect " + name + " in a separate read session" : "No live topic";
    },
    compare(hash?: string) {
      proposed = hash;
      if (observation) result.textContent = describeSchema(topic, observation, proposed);
    },
  };
}
