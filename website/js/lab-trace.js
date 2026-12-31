/* Shared deterministic temperature trace for the message lab and homepage demo. */
(() => {
  'use strict';
  const key = 'sensor-a/temp';
  const sidWorking = 'warm-1';
  const sidAll = 'all-1';
  const topic = 'sensors';
  const epoch = 1;
  const filter = '/temp > 20';

  function data(temp) {
    return {
      sensor: 'sensor-a',
      site: 'hall-a',
      temp
    };
  }

  function image(temp) {
    return { sensorId: key, ...data(temp) };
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
    return {
      ...frame('UPSERT', dseq, sid),
      p: 0,
      offset,
      key,
      version: offset,
      ...(delta ? { delta: true, prev: String(Number(offset) - 1) } : {}),
      data: delta ? { sensorId: key, temp } : image(temp)
    };
  }

  /**
   * @param {boolean} working - temp > 20 filter on the primary sid
   * @param {boolean} delta
   */
  function trace(working, delta) {
    const cut = { 0: '1' };
    return [
      [
        { op: 'HELLO', rid: 'hello', versions: [1], client: 'sensor-dashboard' },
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
      [publish('seed', 21.4), ack('seed', '1')],
      [
        {
          op: 'SUBSCRIBE',
          rid: 'watch',
          sid: sidWorking,
          topic,
          mode: 'snapshot_live',
          ...(working ? { where: filter } : {}),
          delta
        },
        {
          op: 'ACCEPTED',
          rid: 'watch',
          sid: sidWorking,
          epoch,
          topicId: 'sensors-1',
          generation: 'g1',
          partitions: [0]
        }
      ],
      [
        { ...frame('SNAPSHOT_BEGIN', '1'), cut },
        { ...frame('ROWS', '2'), rows: [{ key, version: '1', data: image(21.4) }] },
        { ...frame('SNAPSHOT_END', '3'), cut, count: '1' }
      ],
      [publish('partial', 22), ack('partial', '2'), change('4', '2', 22, { delta, sid: sidWorking })],
      [
        publish('finish', 18.6),
        ack('finish', '3'),
        working
          ? { ...frame('REMOVE', '5'), p: 0, offset: '3', key, reason: 'FILTER_EXIT' }
          : change('5', '3', 18.6, { delta, sid: sidWorking })
      ]
    ];
  }

  /** Frames for the unfiltered subscription through the same broker timeline. */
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
    key,
    sidWorking,
    sidAll,
    topic,
    filter,
    trace,
    dualDelivery,
    image,
    data
  };
})();
