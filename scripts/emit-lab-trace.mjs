// Render website/js/lab-trace.js from the captured loopback session.
import { readFile, writeFile } from "node:fs/promises";

const capture = JSON.parse(await readFile(new URL("../website/data/lab-capture.json", import.meta.url), "utf8"));

function pick(mode, working) {
  const pack = capture[mode];
  const open = pack.traces[`${working ? "warm" : "all"}-${mode}-open`];
  const snap = open[2];
  return { open, snap, partial: pack.partial, finish: pack.finish, hello: pack.hello, seed: pack.seed };
}

const source = `/* Captured loopback trace for the message lab and homepage demo. */
(() => {
  'use strict';
  const key = 'sensor-a/temp';
  const sidWorking = 'warm-1';
  const sidAll = 'all-1';
  const topic = 'sensors';
  const epoch = 1;
  const filter = '/temp > 20';
  const capture = ${JSON.stringify(capture)};

  function data(temp) {
    return { sensor: 'sensor-a', site: 'hall-a', temp };
  }

  function image(temp) {
    const row = capture.full.traces['warm-full-open'][2][1].rows[0].data;
    return { ...row, temp };
  }

  function publish(rid, temp) {
    return { op: 'PUBLISH', rid, topic, key, data: data(temp) };
  }

  function ack(rid, offset) {
    return { op: 'ACK', rid, level: 'APPLIED', offset, achieved: 'APPLIED' };
  }

  function frame(op, dseq, sid = sidWorking) {
    return { op, sid, epoch, dseq };
  }

  function change(dseq, offset, temp, { delta, sid }) {
    const live = (delta ? capture.delta : capture.full).partial.find((f) => f.op === 'UPSERT')
      || (delta ? capture.delta : capture.full).finish.find((f) => f.op === 'UPSERT');
    const payload = delta
      ? { ...(live && live.data ? live.data : { orderId: key, temp }), temp }
      : image(temp);
    return {
      ...frame('UPSERT', dseq, sid),
      p: 0,
      offset,
      key,
      version: offset,
      ...(delta ? { delta: true, prev: String(Number(offset) - 1) } : {}),
      data: payload
    };
  }

  function trace(working, delta) {
    const pack = delta ? capture.delta : capture.full;
    const open = pack.traces[(working ? 'warm' : 'all') + '-' + (delta ? 'delta' : 'full') + '-open'];
    const snap = open[2];
    const partial = pack.partial;
    const finishWorking = delta ? capture.delta.finish : capture.full.finish;
    return [
      pack.hello,
      pack.seed,
      [open[0], open[1]],
      snap,
      partial,
      working
        ? [finishWorking[0], finishWorking[1], finishWorking.find((f) => f.op === 'REMOVE') || finishWorking.at(-1)]
        : [finishWorking[0], finishWorking[1], change('5', '3', 18.6, { delta, sid: working ? sidWorking : sidAll })]
    ];
  }

  function dualDelivery(stage, delta = false) {
    const temp = stage === 0 ? 21.4 : stage === 1 ? 22.0 : 18.6;
    const version = String(stage + 1);
    const broker = { key, version, data: image(temp) };
    const workingRow = stage < 2 ? { key, version, data: image(temp) } : null;
    const allRow = { key, version, data: image(temp) };
    const frames = [];
    if (stage === 0) {
      for (const sid of [sidWorking, sidAll]) {
        frames.push({ ...frame('ROWS', '2', sid), rows: [{ key, version, data: broker.data }] });
      }
    } else if (stage === 1) {
      frames.push(change('4', '2', 22.0, { delta, sid: sidWorking }));
      frames.push(change('4', '2', 22.0, { delta, sid: sidAll }));
    } else if (stage === 2) {
      frames.push({ ...frame('REMOVE', '5'), p: 0, offset: '3', key, reason: 'FILTER_EXIT' });
      frames.push(change('5', '3', 18.6, { delta, sid: sidAll }));
    }
    return { broker, workingRow, allRow, frames };
  }

  window.VOLTS_LAB_TRACE = {
    key, sidWorking, sidAll, topic, filter, trace, dualDelivery, image, data, capture
  };
})();
`;

await writeFile(new URL("../website/js/lab-trace.js", import.meta.url), source);
console.log("Wrote website/js/lab-trace.js from captured session");
