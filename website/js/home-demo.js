(() => {
  'use strict';
  const root = document.querySelector('.home-demo');
  if (!root || !window.VOLTS_LAB_TRACE) return;
  const { key, dualDelivery, image } = window.VOLTS_LAB_TRACE;
  const fmt = n => Number(n).toLocaleString('en-GB');
  const stages = [
    { label: 'Published', step: 0 },
    { label: 'Partial fill', step: 1 },
    { label: 'Final fill', step: 2 }
  ];
  let stage = 0;
  let showFrames = false;
  let frameIdx = 0;

  root.innerHTML = `<p class="home-demo-label"><strong>Local simulation</strong> · Order ${key} · ${image(0).symbol} · qty ${fmt(120000)}</p>
<div class="home-demo-stages" role="group" aria-label="Order lifecycle stage">
${stages.map((s, i) => `<button type="button" data-stage="${i}">${s.label}</button>`).join('')}
</div>
<div class="home-demo-shift">
  <button type="button" class="home-demo-prior">Previous</button>
  <button type="button" class="home-demo-reset">Reset</button>
  <button type="button" class="home-demo-next">Next</button>
</div>
<div class="home-demo-grid" aria-live="polite"></div>
<p class="home-demo-note"></p>
<label class="home-demo-frames"><input type="checkbox" id="home-demo-frames-toggle"/> Inspect frames</label>
<div class="home-demo-inspect" hidden>
  <div class="home-demo-frame-toolbar"><button type="button" class="home-demo-copy">Copy frame</button>
  <a class="home-demo-lab" href="#lab">Open in message lab</a></div>
  <pre class="home-demo-code" tabindex="0"></pre>
</div>
<details class="home-demo-fallback"><summary>Lifecycle table (static)</summary>
<table><thead><tr><th>Stage</th><th>Broker</th><th>Working orders</th><th>All orders</th></tr></thead>
<tbody>
<tr><td>Published</td><td>v1 · 0 filled</td><td>120,000 remaining</td><td>120,000 remaining</td></tr>
<tr><td>Partial fill</td><td>v2 · 54,000 filled</td><td>66,000 remaining</td><td>66,000 remaining</td></tr>
<tr><td>Final fill</td><td>v3 · 120,000 filled</td><td>REMOVE · FILTER_EXIT</td><td>Filled · 0 remaining</td></tr>
</tbody></table>
</details>`;
  const live = document.createElement('div');
  live.className = 'sr-only';
  live.setAttribute('aria-live', 'polite');
  live.setAttribute('aria-atomic', 'true');
  root.prepend(live);

  const grid = root.querySelector('.home-demo-grid');
  const note = root.querySelector('.home-demo-note');
  const inspect = root.querySelector('.home-demo-inspect');
  const code = root.querySelector('.home-demo-code');
  const prior = root.querySelector('.home-demo-prior');
  const next = root.querySelector('.home-demo-next');
  const reset = root.querySelector('.home-demo-reset');
  const labLink = root.querySelector('.home-demo-lab');
  const toggle = root.querySelector('#home-demo-frames-toggle');

  function rowView(title, row, empty) {
    if (!row) return `<section class="home-demo-view"><h3>${title}</h3><p class="home-demo-empty">${empty}</p></section>`;
    const pct = Math.round((100 * Number(row.data.filled)) / row.data.qty);
    const rem = row.data.qty - Number(row.data.filled);
    return `<section class="home-demo-view"><h3>${title}</h3>
      <p><strong>${row.key}</strong> · ${row.data.symbol} · v${row.version}</p>
      <p class="home-demo-metrics"><span>${fmt(Number(row.data.filled))} filled</span> · <span>${fmt(rem)} remaining</span></p>
      <p>${row.data.status} · ${pct}%</p></section>`;
  }

  function render() {
    const d = dualDelivery(stage);
    grid.innerHTML =
      rowView('Broker state', d.broker, 'No row') +
      rowView('Working orders subscription', d.workingRow, 'No row · FILTER_EXIT') +
      rowView('All orders subscription', d.allRow, 'No row');
    const messages = [
      `${key} published at version 1 with zero filled and 120,000 shares remaining on all views.`,
      `Partial fill: version 2 with 54,000 filled and 66,000 remaining. Both subscriptions show the row.`,
      `Final fill: broker retains version 3 with 120,000 filled. REMOVE applies only to the working-orders subscription; all orders still shows the filled record.`
    ];
    note.textContent = messages[stage];
    live.textContent = stages[stage].label + '. ' + messages[stage];
    root.querySelectorAll('[data-stage]').forEach((b, i) =>
      b.setAttribute('aria-pressed', String(i === stage)));
    prior.disabled = stage === 0;
    next.disabled = stage === stages.length - 1;
    if (showFrames) {
      const frames = dualDelivery(stage).frames;
      if (!frames.length) {
        code.textContent = JSON.stringify({
          op: 'ROWS',
          note: 'Snapshot image at cut 1 after subscribe — open the message lab for the full handshake.',
          rows: [{ key, version: '1', data: image(0) }]
        }, null, 2);
      } else {
        frameIdx = Math.min(frameIdx, frames.length - 1);
        code.textContent = JSON.stringify(frames[frameIdx], null, 2);
      }
    }
  }

  function setStage(n) {
    stage = Math.max(0, Math.min(stages.length - 1, n));
    frameIdx = 0;
    render();
  }

  root.querySelectorAll('[data-stage]').forEach(b => b.onclick = () => setStage(Number(b.dataset.stage)));
  prior.onclick = () => setStage(stage - 1);
  next.onclick = () => setStage(stage + 1);
  reset.onclick = () => setStage(0);
  toggle.onchange = () => {
    showFrames = toggle.checked;
    inspect.hidden = !showFrames;
    render();
  };
  root.querySelector('.home-demo-copy').onclick = () => {
    const frames = dualDelivery(stage).frames;
    const txt = frames.length ? JSON.stringify(frames[frameIdx], null, 2) : code.textContent;
    window.guide?.copy(txt);
  };
  setStage(0);
})();