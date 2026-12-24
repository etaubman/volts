/** Valid broker `PUBLISH` frames for console demo / load actions (flux.json.v1). */
export type DemoPublishFrame = {
  op: "PUBLISH";
  rid: string;
  topic: string;
  key: string;
  delete: false;
  data: {
    region: string;
    status: string;
    desk: string;
    filled: string;
  };
};

export function buildDemoPublishFrame(
  topic: string,
  index: number,
  nowMs = Date.now(),
): DemoPublishFrame {
  return {
    op: "PUBLISH",
    rid: `demo-burst-${nowMs}-${index}`,
    topic,
    key: `demo-${index % 16}`,
    delete: false,
    data: {
      region: index % 2 === 0 ? "EMEA" : "AMER",
      status: "WORKING",
      desk: "desk-console",
      filled: String(index % 8),
    },
  };
}

export function buildWorkbenchPublishFrame(
  topic: string,
  nowMs = Date.now(),
): DemoPublishFrame {
  return {
    op: "PUBLISH",
    rid: "wb-pub",
    topic,
    key: `test-${nowMs}`,
    delete: false,
    data: {
      region: "EMEA",
      status: "WORKING",
      desk: "desk-ui",
      filled: "0",
    },
  };
}