/* Shared deterministic S-1048 trace for the message lab and product homepage demo. */
(() => {
  'use strict';
  const key = 'S-1048';
  const sidWorking = 'screen-1';
  const sidAll = 'screen-all';
  const topic = 'sensors';
  const epoch = 1;

  function data(n) {
    return {
      sensor: 'sensor-a',
      site: 'hall-a',
      status: n === 120000 ? 'OFFLINE' : 'ONLINE',
      threshold: 120000,
      value: String(n)
    };
  }

  function image(n) {
    return { sensorId: key, ...data(n) };
  }

  function publish(rid, n) {
    return { op: 'PUBLISH', rid, topic, key, data: data(n) };
  }

  function ack(rid, offset) {
    return { op: 'ACK', rid, level: 'APPLIED', offset, achieved: 'APPLIED' };
  }

  function frame(op, dseq, sid = sidWorking) {
    return { op, sid, epoch, dseq };
  }

  function change(dseq, offset, n, { working, delta, sid }) {
    return {
      ...frame('UPSERT', dseq, sid),
      p: 0,
      offset,
      key,
      version: offset,
      ...(delta ? { delta: true, prev: String(Number(offset) - 1) } : {}),
      data: delta
        ? { sensorId: key, value: String(n), ...(n === 120000 ? { status: 'OFFLINE' } : {}) }
        : image(n)
    };
  }

  /**
   * @param {boolean} working - online-only filter on the primary sid
   * @param {boolean} delta
   */
  function trace(working, delta) {
    const cut = { 0: '1' };
    return [
      [
        { op: 'HELLO', rid: 'hello', versions: [1], client: 'volts-guide' },
        {
          op: 'WELCOME',
          rid: 'hello',
          version: 1,
          sessionId: 'guide-1',
          generation: 'g1',
          role: 'primary',
          heartbeatSecs: 2
        }
      ],
      [publish('seed', 0), ack('seed', '1')],
      [
        {
          op: 'SUBSCRIBE',
          rid: 'watch',
          sid: sidWorking,
          topic,
          mode: 'snapshot_live',
          ...(working ? { where: "/status = 'ONLINE'" } : {}),
          delta
        },
        {
          op: 'ACCEPTED',
          rid: 'watch',
          sid: sidWorking,
          epoch,
          topicId: 'orders-fixture-sensors',
          generation: 'g1',
          partitions: [0]
        }
      ],
      [
        { ...frame('SNAPSHOT_BEGIN', '1'), cut },
        { ...frame('ROWS', '2'), rows: [{ key, version: '1', data: image(0) }] },
        { ...frame('SNAPSHOT_END', '3'), cut, count: '1' }
      ],
      [publish('partial', 54000), ack('partial', '2'), change('4', '2', 54000, { working, delta, sid: sidWorking })],
      [
        publish('finish', 120000),
        ack('finish', '3'),
        working
          ? { ...frame('REMOVE', '5'), p: 0, offset: '3', key, reason: 'FILTER_EXIT' }
          : change('5', '3', 120000, { working, delta, sid: sidWorking })
      ]
    ];
  }

  /** Frames for the unfiltered subscription through the same broker timeline. */
  function dualDelivery(stage, delta = false) {
    const filled = stage === 0 ? 0 : stage === 1 ? 54000 : 120000;
    const version = String(stage + 1);
    const broker = { key, version, data: image(filled) };
    const workingRow =
      stage < 2 ? { key, version, data: image(filled) } : null;
    const allRow = { key, version, data: image(filled) };
    const frames = [];
    if (stage === 0) {
      for (const sid of [sidWorking, sidAll]) {
        frames.push({ ...frame('ROWS', '2', sid), rows: [{ key, version, data: broker.data }] });
      }
    } else if (stage === 1) {
      frames.push(change('4', '2', 54000, { working: true, delta, sid: sidWorking }));
      frames.push(change('4', '2', 54000, { working: false, delta, sid: sidAll }));
    } else if (stage === 2) {
      frames.push({ ...frame('REMOVE', '5'), p: 0, offset: '3', key, reason: 'FILTER_EXIT' });
      frames.push(change('5', '3', 120000, { working: false, delta, sid: sidAll }));
    }
    return { broker, workingRow, allRow, frames };
  }

  window.VOLTS_LAB_TRACE = {
    key,
    sidWorking,
    sidAll,
    topic,
    trace,
    dualDelivery,
    image,
    data
  };
})();
