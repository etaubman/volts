// Instrument a single visible quote in a 120-row ranked window.
async ({url, token, capabilities, request}) => {
  const now = () => performance.timeOrigin + performance.now();
  const canvas = document.querySelector("canvas");
  const g = canvas.getContext("2d");
  const log = window.desk = {events: [], visibility: [], errors: [], gaps: []};
  function visibility() {
    log.visibility.push([now(), document.visibilityState]);
  }
  visibility();
  document.addEventListener("visibilitychange", visibility);
  let previous;
  function tick(t) {
    if (previous && t - previous > 25) log.gaps.push([now(), t - previous]);
    previous = t;
    requestAnimationFrame(tick);
  }
  requestAnimationFrame(tick);

  const ws = new WebSocket(url);
  const send = obj => ws.send(JSON.stringify(obj));
  ws.onopen = () => send({op: "HELLO", rid: "h", versions: [1], client: "tab",
                          capabilities, token});
  return new Promise((resolve, reject) => {
    const fail = reason => {
      log.errors.push(String(reason));
      reject(new Error(reason));
    };
    ws.onerror = () => fail("socket error");
    ws.onclose = () => fail("socket closed");
    let serial = 0, epoch, pending;
    const rows = new Map();
    ws.onmessage = e => {
      const receive = now();
      const m = JSON.parse(e.data);
      if (m.op === "HEARTBEAT") return;
      if (m.op === "WELCOME") return send(request);
      if (m.op === "ACCEPTED") {
        epoch = m.epoch;
        return;
      }
      if (m.epoch !== epoch || Number(m.dseq) !== ++serial || m.sid !== "market")
        return fail("unexpected frame " + m.op);
      switch (m.op) {
        case "SNAPSHOT_BEGIN":
        case "QUERY_DIFF_BEGIN":
          return;
        case "ROWS":
          for (const row of m.rows) rows.set(row.data.symbol, row.data.seq);
          return;
        case "SNAPSHOT_END":
          for (let i = 0; i < 120; i++)
            if (rows.get(i) !== 0) return fail("seed image");
          resolve(true);
          return;
        case "UPSERT":
          if (m.data.desk !== 0 || m.data.symbol !== 20 || m.rank !== 20 || pending)
            return fail("unexpected row");
          pending = {id: m.data.seq, receive};
          return;
        case "QUERY_DIFF_END": {
          if (!pending || Number(m.cut.offset) !== 125 + pending.id)
            return fail("cut mismatch");
          const item = pending;
          pending = null;
          rows.set(20, item.id);
          item.apply = now();
          log.events.push(item);
          requestAnimationFrame(() => {
            item.animationFrame = now();
            item.visible = document.visibilityState;
            g.fillStyle = "white";
            g.fillRect(0, 0, canvas.width, canvas.height);
            g.fillStyle = "black";
            g.font = "16px monospace";
            for (let i = 20; i < 100; i++)
              g.fillText("Q" + String(i).padStart(3, "0") + "  " + rows.get(i),
                         ((i-20) % 4) * 130 + 8, 60 + Math.floor((i-20) / 4) * 21);
            // A frame carries a binary update ID plus a fixed sync word.
            for (let bit = 0; bit < 16; bit++) {
              g.fillStyle = ((0xa500 | item.id) >> bit) & 1 ? "black" : "white";
              g.fillRect(bit * 12, 0, 12, 24);
            }
          });
          return;
        }
        default: fail("unexpected " + m.op);
      }
    };
  });
}
