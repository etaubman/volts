/* Captured loopback trace for the message lab and homepage demo. */
(() => {
  'use strict';
  const key = 'sensor-a/temp';
  const sidWorking = 'warm-1';
  const sidAll = 'all-1';
  const topic = 'sensors';
  const epoch = 1;
  const filter = '/temp > 20';
  const capture = {"source":"loopback flux.json.v1 session","normalized":["sessionId","generation","topicId"],"note":"Display uses captured data objects. The Node walkthrough filters on status; this lab filters on temp.","full":{"hello":[{"op":"HELLO","rid":"hello","versions":[1],"client":"sensor-dashboard"},{"authRevision":0,"capabilities":[],"epoch":1,"generation":"g1","heartbeatSecs":2,"leaderWs":"ws://127.0.0.1:43069/v1/ws","limits":{"maxBatchEntries":256,"maxFrameBytes":1048576,"maxNesting":32,"maxPayloadBytes":262144,"maxSubscriptions":128},"op":"WELCOME","policyEpoch":1,"principal":null,"rid":"hello","role":"primary","sessionId":"guide-1","version":1}],"seed":[{"op":"PUBLISH","rid":"seed","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":21.4}},{"achieved":"APPLIED","level":"APPLIED","offset":"1","op":"ACK","rid":"seed"}],"traces":{"warm-full-open":[{"op":"SUBSCRIBE","rid":"watch","sid":"warm-1","topic":"sensors","mode":"snapshot_live","delta":false,"where":"/temp > 20"},{"epoch":1,"generation":"g1","op":"ACCEPTED","partitions":[0],"rid":"watch","sid":"warm-1","topicId":"sensors-1"},[{"cut":{"0":"1"},"dseq":"1","epoch":1,"op":"SNAPSHOT_BEGIN","sid":"warm-1"},{"op":"ROWS","sid":"warm-1","epoch":1,"dseq":"2","rows":[{"key":"sensor-a/temp","version":"1","data":{"filled":"0","orderId":"sensor-a/temp","region":"EMEA","sensor":"sensor-a","site":"hall-a","status":"WORKING","temp":21.4}}]},{"count":"1","cut":{"0":"1"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"warm-1"}]],"all-full-open":[{"op":"SUBSCRIBE","rid":"watch","sid":"all-1","topic":"sensors","mode":"snapshot_live","delta":false},{"epoch":1,"generation":"g1","op":"ACCEPTED","partitions":[0],"rid":"watch","sid":"all-1","topicId":"sensors-1"},[{"cut":{"0":"1"},"dseq":"1","epoch":1,"op":"SNAPSHOT_BEGIN","sid":"all-1"},{"op":"ROWS","sid":"all-1","epoch":1,"dseq":"2","rows":[{"key":"sensor-a/temp","version":"1","data":{"filled":"0","orderId":"sensor-a/temp","region":"EMEA","sensor":"sensor-a","site":"hall-a","status":"WORKING","temp":21.4}}]},{"count":"1","cut":{"0":"1"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"all-1"}]]},"partial":[{"op":"PUBLISH","rid":"partial","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":22}},{"achieved":"APPLIED","level":"APPLIED","offset":"2","op":"ACK","rid":"partial"},{"op":"UPSERT","sid":"warm-1","epoch":1,"dseq":"4","p":0,"offset":"2","key":"sensor-a/temp","version":"2","data":{"filled":"0","orderId":"sensor-a/temp","region":"EMEA","sensor":"sensor-a","site":"hall-a","status":"WORKING","temp":22}}],"finish":[{"op":"PUBLISH","rid":"finish","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":18.6}},{"achieved":"APPLIED","level":"APPLIED","offset":"3","op":"ACK","rid":"finish"},{"op":"REMOVE","sid":"warm-1","epoch":1,"dseq":"5","p":0,"offset":"3","key":"sensor-a/temp","reason":"FILTER_EXIT"}],"delta":false},"delta":{"hello":[{"op":"HELLO","rid":"hello","versions":[1],"client":"sensor-dashboard"},{"authRevision":0,"capabilities":[],"epoch":1,"generation":"g1","heartbeatSecs":2,"leaderWs":"ws://127.0.0.1:45105/v1/ws","limits":{"maxBatchEntries":256,"maxFrameBytes":1048576,"maxNesting":32,"maxPayloadBytes":262144,"maxSubscriptions":128},"op":"WELCOME","policyEpoch":1,"principal":null,"rid":"hello","role":"primary","sessionId":"guide-1","version":1}],"seed":[{"op":"PUBLISH","rid":"seed","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":21.4}},{"achieved":"APPLIED","level":"APPLIED","offset":"1","op":"ACK","rid":"seed"}],"traces":{"warm-delta-open":[{"op":"SUBSCRIBE","rid":"watch","sid":"warm-1","topic":"sensors","mode":"snapshot_live","delta":true,"where":"/temp > 20"},{"epoch":1,"generation":"g1","op":"ACCEPTED","partitions":[0],"rid":"watch","sid":"warm-1","topicId":"sensors-1"},[{"cut":{"0":"1"},"dseq":"1","epoch":1,"op":"SNAPSHOT_BEGIN","sid":"warm-1"},{"op":"ROWS","sid":"warm-1","epoch":1,"dseq":"2","rows":[{"key":"sensor-a/temp","version":"1","data":{"filled":"0","orderId":"sensor-a/temp","region":"EMEA","sensor":"sensor-a","site":"hall-a","status":"WORKING","temp":21.4}}]},{"count":"1","cut":{"0":"1"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"warm-1"}]],"all-delta-open":[{"op":"SUBSCRIBE","rid":"watch","sid":"all-1","topic":"sensors","mode":"snapshot_live","delta":true},{"epoch":1,"generation":"g1","op":"ACCEPTED","partitions":[0],"rid":"watch","sid":"all-1","topicId":"sensors-1"},[{"cut":{"0":"1"},"dseq":"1","epoch":1,"op":"SNAPSHOT_BEGIN","sid":"all-1"},{"op":"ROWS","sid":"all-1","epoch":1,"dseq":"2","rows":[{"key":"sensor-a/temp","version":"1","data":{"filled":"0","orderId":"sensor-a/temp","region":"EMEA","sensor":"sensor-a","site":"hall-a","status":"WORKING","temp":21.4}}]},{"count":"1","cut":{"0":"1"},"dseq":"3","epoch":1,"op":"SNAPSHOT_END","sid":"all-1"}]]},"partial":[{"op":"PUBLISH","rid":"partial","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":22}},{"achieved":"APPLIED","level":"APPLIED","offset":"2","op":"ACK","rid":"partial"},{"op":"UPSERT","sid":"warm-1","epoch":1,"dseq":"4","p":0,"offset":"2","key":"sensor-a/temp","version":"2","prev":"1","delta":true,"data":{"orderId":"sensor-a/temp","temp":22}}],"finish":[{"op":"PUBLISH","rid":"finish","topic":"sensors","key":"sensor-a/temp","data":{"sensor":"sensor-a","site":"hall-a","temp":18.6}},{"achieved":"APPLIED","level":"APPLIED","offset":"3","op":"ACK","rid":"finish"},{"op":"REMOVE","sid":"warm-1","epoch":1,"dseq":"5","p":0,"offset":"3","key":"sensor-a/temp","reason":"FILTER_EXIT"}],"delta":true}};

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
