;
(() => {
  const root = document.querySelector('.lab-slot');
  if (!root) return;
  const key = 'P-1048',
    sid = 'screen-1',
    topic = 'orders',
    epoch = 1;
  const caption = ['Connect', 'Publish', 'Subscribe', 'Snapshot', 'Partial fill', 'Final fill'];

  /**
   * Build a deterministic teaching trace for one key on one partition.
   * Stages group related messages for display. A live client must correlate
   * replies by rid and deliveries by sid even when an update beats its ACK.
   */
  function trace(working, delta) {
    const cut = {
      '0': '1'
    };
    const data = n => ({
      symbol: 'VOD.L',
      region: 'EMEA',
      status: n === 120000 ? 'FILLED' : 'WORKING',
      qty: 120000,
      filled: String(n)
    });
    const image = n => ({
      orderId: key,
      ...data(n)
    });
    const publish = (rid, n) => ({
      op: 'PUBLISH',
      rid,
      topic,
      key,
      data: data(n)
    });
    const ack = (rid, offset) => ({
      op: 'ACK',
      rid,
      level: 'APPLIED',
      offset,
      achieved: 'APPLIED'
    });
    const frame = (op, dseq) => ({
      op,
      sid,
      epoch,
      dseq
    });
    // Every publish in this trace changes the same key. Only here can prev
    // be computed by subtraction. A real stream can interleave other keys.
    const change = (dseq, offset, n) => ({
      ...frame('UPSERT', dseq),
      p: 0,
      offset,
      key,
      version: offset,
      ...(delta ? {
        delta: true,
        prev: String(Number(offset) - 1)
      } : {}),
      data: delta ? {
        orderId: key,
        filled: String(n),
        ...(n === 120000 ? {
          status: 'FILLED'
        } : {})
      } : image(n)
    });
    return [
      [{
          op: 'HELLO',
          rid: 'hello',
          versions: [1],
          client: 'volts-guide'
        },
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
      [{
          op: 'SUBSCRIBE',
          rid: 'watch',
          sid,
          topic,
          mode: 'snapshot_live',
          ...(working ? {
            where: "/status = 'WORKING'"
          } : {}),
          delta
        },
        {
          op: 'ACCEPTED',
          rid: 'watch',
          sid,
          epoch,
          topicId: 'orders-fixture',
          generation: 'g1',
          partitions: [0]
        }
      ],
      [{
          ...frame('SNAPSHOT_BEGIN', '1'),
          cut
        },
        {
          ...frame('ROWS', '2'),
          rows: [{
            key,
            version: '1',
            data: image(0)
          }]
        },
        {
          ...frame('SNAPSHOT_END', '3'),
          cut,
          count: '1'
        }
      ],
      [publish('partial', 54000), ack('partial', '2'), change('4', '2', 54000)],
      [publish('finish', 120000), ack('finish', '3'), working ? {
        ...frame('REMOVE', '5'),
        p: 0,
        offset: '3',
        key,
        reason: 'FILTER_EXIT'
      } : change('5', '3', 120000)]
    ];
  }
  let step = 3,
    working = true,
    delta = false,
    selected = 1;
  const choose = name => root.querySelector('.lab-' + name);
  const buttons = (group, key) => root.querySelectorAll(`.lab-${group} [data-lab-${key}]`);
  const fmt = n => Number(n).toLocaleString('en-GB');
  const dataView = (name, desc, row, empty, change) => {
    const seen = row && row.data,
      pct = seen ? Math.round(100 * Number(seen.filled) / seen.qty) : 0;
    return `<section class="lab-view"><div class="lab-line"><b>${name}</b><span>${desc}</span></div>${seen?
      `<div class="lab-id"><strong>${row.key}</strong> · ${seen.symbol} <span>v${row.version}</span></div>
       <div class="lab-values">${fmt(seen.filled)} <span>/ ${fmt(seen.qty)} filled</span></div>
       <div class="lab-track"><i class="fill-${pct}"></i></div>
       <div class="lab-line"><span>${seen.status} · ${pct}%</span><b>${change}</b></div>`:
      `<div class="lab-empty">${empty}</div>`}</section>`;
  };
  root.innerHTML = `<div class="lab-switch">
    <div class="lab-filters" role="group" aria-label="Subscription filter">
      <button type="button" data-lab-filter="working">Working orders</button>
      <button type="button" data-lab-filter="all">All orders</button>
    </div>
    <button type="button" class="lab-delta"><span aria-hidden="true"></span>Delta updates</button>
  </div>
  <div class="lab-steps" role="group" aria-label="Trace stages">
    ${caption.map((s,i)=>`<button type="button" data-lab-step="${i}"><span>0${i+1}</span> ${s}</button>`).join('')}
  </div>
  <div class="lab-shift"><button type="button" class="lab-prior">← Earlier</button>
    <b class="lab-phase" aria-live="polite"></b><button type="button" class="lab-next">Later →</button></div>
  <div class="lab-panes"></div>
  <div class="lab-explain" aria-live="polite"></div>
  <div class="lab-inspect"><div class="lab-caption"><span>Frames in this step</span>
    <button type="button" class="lab-copy">Copy frame</button></div>
    <div class="lab-tabs" role="group" aria-label="Choose a frame"></div>
    <div class="lab-direction"></div>
    <pre class="lab-code" tabindex="0" aria-label="Selected message JSON"></pre>
  </div>`;

  function current() {
    return trace(working, delta)[step][selected];
  }

  function showFrame() {
    const f = current(),
      outgoing = ['HELLO', 'SUBSCRIBE', 'PUBLISH'].includes(f.op);
    buttons('tabs', 'frame').forEach((b, i) => b.setAttribute('aria-pressed', i === selected));
    choose('direction').textContent = (outgoing ? 'Client → broker' : 'Broker → client') +
      (f.op === 'WELCOME' ? '   ·   Abbreviated metadata' : f.dseq ? '   ·   dseq ' + f.dseq : '   ·   rid ' + f.rid);
    const code = choose('code');
    // Only the fixed trace above reaches this HTML formatter. Copy the raw
    // frame separately so syntax highlighting never enters the JSON.
    const compact = JSON.stringify(f, null, 2).replace(/\[\s+(\d+)\s+\]/g, '[$1]').replace(/\{\s+"0": "1"\s+\}/g, '{"0": "1"}');
    code.innerHTML = compact.replace(/"([^"]+)"(\s*:)?/g, (m, word, colon) => colon ? m : `<span>"${word}"</span>`)
      .replace(/,\n  (?="(?:rid|epoch|dseq|sid|p|offset|version|prev|key|topic|delta|generation|mode|partitions|level|achieved|heartbeatSecs|role|count|cut|client|versions|sessionId)")/g, ', ')
      .replace(/,\n    (?="(?:region|qty|status|symbol|filled)")/g, ', ');
    code.scrollTop = 0;
  }

  /**
   * Rebuild both views through the end of the selected stage. Replaying the
   * short prefix makes backward steps and filter changes deterministic.
   * Selecting a frame within a stage changes only the inspector.
   */
  function draw() {
    const series = trace(working, delta),
      frames = series[step];
    let broker, client;
    for (const m of series.slice(0, step + 1).flat()) {
      if (m.op === 'PUBLISH') broker = {
        key,
        version: String(Number(broker?.version || 0) + 1),
        data: {
          ...m.data,
          orderId: key
        }
      };
      // This stage contains one ROWS frame followed by SNAPSHOT_END. No
      // intermediate render can expose a partially staged snapshot.
      if (m.op === 'ROWS') client = m.rows[0];
      if (m.op === 'UPSERT') client = {
        key,
        version: m.version,
        data: m.delta ? {
          ...client.data,
          ...m.data
        } : m.data
      };
      // FILTER_EXIT changes membership while the broker retains the fill.
      if (m.op === 'REMOVE') client = null;
    }
    const change = step === 4 ? '+54,000' : step === 5 ? '+66,000' : '';
    buttons('filters', 'filter').forEach((b, i) => b.setAttribute('aria-pressed', i === Number(!working)));
    choose('delta').setAttribute('aria-pressed', delta);
    buttons('steps', 'step').forEach((b, i) => b.setAttribute('aria-pressed', step === i));
    choose('prior').disabled = step === 0;
    choose('next').disabled = step === 5;
    choose('phase').textContent = `${step+1} / 6   ·   ${caption[step]}`;
    choose('panes').innerHTML = dataView('Broker', 'orders', broker, 'No published rows', change) +
      dataView('Subscriber', step < 2 ? '—' : working ? 'Working' : 'All', client,
        step < 2 ? 'No subscription' : step === 2 ? 'Awaiting snapshot' : '0 rows · FILTER_EXIT', change);
    choose('explain').textContent = [
      'The broker accepts version 1. The publisher and the subscriber share this session.',
      'The first write creates P-1048 at offset 1. The screen has no subscription yet.',
      'ACCEPTED registers the subscription. ' + (working ? 'Only working orders qualify.' : 'Every status qualifies.') + (delta ? ' Deltas apply after the initial image.' : ''),
      'ROWS stages the order at cut 1. SNAPSHOT_END makes the complete image visible.',
      delta ? 'Merge the changed fields into version 1 only if prev matches. The quantity and symbol survive.' : 'The full UPSERT replaces version 1. Both views now show 54,000 filled and 66,000 left.',
      working ? 'The final fill takes the order out of the filter. REMOVE clears the screen row while the broker retains version 3.' : 'The completed order still matches. ' + (delta ? 'Apply the new status and fill to version 2.' : 'The full UPSERT replaces the partial fill.')
    ][step];
    choose('tabs').innerHTML = frames.map((f, i) => `<button type="button" data-lab-frame="${i}">${f.op}</button>`).join('');
    showFrame();
  }

  function move(i) {
    step = i;
    selected = [1, 1, 0, 1, 2, 2][step];
    draw();
  }
  choose('prior').onclick = () => move(Math.max(0, step - 1));
  choose('next').onclick = () => move(Math.min(5, step + 1));
  buttons('steps', 'step').forEach((b, i) => b.onclick = () => move(i));
  buttons('filters', 'filter').forEach((b, i) => b.onclick = () => {
    working = i === 0;
    draw()
  });
  choose('delta').onclick = () => {
    delta = !delta;
    draw()
  };
  choose('tabs').onclick = e => {
    const b = e.target.closest('[data-lab-frame]');
    if (!b) return;
    selected = Number(b.dataset.labFrame);
    showFrame();
  };
  choose('copy').onclick = async () => {
    const txt = JSON.stringify(current(), null, 2);
    if (window.guide?.copy) await window.guide.copy(txt);
    else try {
      await navigator.clipboard.writeText(txt)
    } catch {
      window.prompt('Copy the selected frame', txt)
    }
  };
  draw();
})();
