(() => {
  const root = document.querySelector('.lab-slot');
  if (!root) return;
  const { key, sidWorking: sid, trace } = window.VOLTS_LAB_TRACE;
  const caption = ['Connect', 'Publish', 'Subscribe', 'Snapshot', 'Value update', 'Leave filter'];

  if (!trace) return;
  let step = 3,
    working = true,
    delta = false,
    selected = 1;
  const choose = name => root.querySelector('.lab-' + name);
  const buttons = (group, key) => root.querySelectorAll(`.lab-${group} [data-lab-${key}]`);
  const dataView = (name, desc, row, empty, change) => {
    const seen = row && row.data;
    return `<section class="lab-view"><div class="lab-line"><b>${name}</b><span>${desc}</span></div>${seen?
      `<div class="lab-id"><strong>${row.key}</strong> · ${seen.sensor} <span>v${row.version}</span></div>
       <div class="lab-values">${Number(seen.temp).toFixed(1)} <span>°C</span></div>
       <div class="lab-line"><span>${seen.temp > 20 ? 'Above 20 °C' : 'At or below 20 °C'}</span><b>${change}</b></div>`:
      `<div class="lab-empty">${empty}</div>`}</section>`;
  };
  root.innerHTML = `<div class="lab-switch">
    <div class="lab-filters" role="group" aria-label="Subscription filter">
      <button type="button" data-lab-filter="working">Warm readings</button>
      <button type="button" data-lab-filter="all">All readings</button>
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
      .replace(/,\n    (?="(?:site|temp|sensor|orderId|region|status|filled)")/g, ', ');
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
          ...(broker?.data || {}),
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
      // FILTER_EXIT changes membership while the broker retains the offline row.
      if (m.op === 'REMOVE') client = null;
    }
    const change = step === 4 ? '22.0 °C' : step === 5 ? '18.6 °C' : '';
    buttons('filters', 'filter').forEach((b, i) => b.setAttribute('aria-pressed', i === Number(!working)));
    choose('delta').setAttribute('aria-pressed', delta);
    buttons('steps', 'step').forEach((b, i) => b.setAttribute('aria-pressed', step === i));
    choose('prior').disabled = step === 0;
    choose('next').disabled = step === 5;
    choose('phase').textContent = `${step+1} / 6   ·   ${caption[step]}`;
    choose('panes').innerHTML = dataView('Broker', 'sensors', broker, 'No published rows', change) +
      dataView('Subscriber', step < 2 ? '—' : working ? 'Warm' : 'All', client,
        step < 2 ? 'No subscription' : step === 2 ? 'Awaiting snapshot' : '0 rows · FILTER_EXIT', change);
    choose('explain').textContent = [
      'The broker accepts version 1. The publisher and the subscriber share this session.',
      'The first write creates sensor-a/temp at offset 1. The subscriber has no subscription yet.',
      'ACCEPTED registers the subscription. ' + (working ? 'Only readings above 20 °C qualify.' : 'Every reading qualifies.') + (delta ? ' Deltas apply after the initial image.' : ''),
      'ROWS stages the reading at cut 1. SNAPSHOT_END makes the complete image visible.',
      delta ? 'Merge the changed fields into version 1 only if prev matches. The sensor name survives.' : 'The full UPSERT replaces version 1. Both views now show 22.0 °C.',
      working ? 'The reading falls to 18.6 °C and leaves the filter. REMOVE clears the filtered row while the broker retains version 3.' : 'The cooler reading still matches the unfiltered subscription. ' + (delta ? 'Apply the new temperature to version 2.' : 'The full UPSERT replaces the earlier value.')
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
