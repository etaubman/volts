(() => {
  'use strict';
  const root = document.querySelector('.home-demo');
  const source = window.VOLTS_LAB_TRACE;
  if (!root || !source) return;
  const stages = ['Publish', 'Value update', 'Leave filter'];
  const names = ['Filtered · temp > 20', 'All readings'];
  const find = selector => root.querySelector(selector);
  const node = (title, index) => `<button type="button" class="flow-reader" data-reader="${index}" aria-controls="demo-inspector">
    <span>${title}</span><strong></strong><small></small>
  </button>`;
  root.innerHTML = `
    <div class="flow-title"><strong>One reading, two subscriptions</strong><span>Simulation</span></div>
    <div class="flow-steps" role="group" aria-label="Sensor lifecycle">
      ${stages.map((label,i) => `<button type="button" data-stage="${i}">${label}</button>`).join('')}
    </div>
    <div class="flow-board">
      <div class="flow-reading">
        <div><strong>${source.key}</strong> <small>sensors</small><b id="demo-version"></b></div>
        <div><span id="demo-temp"></span><strong>°C</strong></div>
      </div>
      <svg class="flow-fork" viewBox="0 0 400 48" preserveAspectRatio="none" aria-hidden="true">
        <path d="M200 0V12Q200 24 188 24H112Q100 24 100 36V48"/>
        <path d="M200 0V12Q200 24 212 24H288Q300 24 300 36V48"/>
        <circle cx="100" cy="44" r="3"/><circle cx="300" cy="44" r="3"/>
      </svg>
      <div class="flow-readers" role="group" aria-label="Inspect a delivery">${names.map(node).join('')}</div>
    </div>
    <div class="flow-note" aria-live="polite" aria-atomic="true"></div>
    <div class="flow-foot">
      <button type="button" aria-controls="demo-inspector" aria-expanded="false" class="flow-open">Inspect JSON</button>
      <a href="#lab">Open playground →</a>
    </div>
    <div id="demo-inspector" hidden>
      <div class="codebox"><div><span></span><button class="copy">Copy</button></div>
        <pre tabindex="0"><code></code></pre></div>
    </div>`;
  let stage = 1;
  let reader = 0;
  const inspector = find('#demo-inspector');
  function render() {
    const { broker, frames } = source.dualDelivery(stage);
    root.dataset.stageIndex = String(stage);
    find('#demo-version').textContent = 'v' + broker.version;
    find('#demo-temp').textContent = Number(broker.data.temp).toFixed(1);
    root.querySelectorAll('[data-stage]').forEach((b,i) => b.setAttribute('aria-pressed',i === stage));
    root.querySelectorAll('[data-reader]').forEach((b,i) => {
      const exit = frames[i].op === 'REMOVE';
      b.setAttribute('aria-pressed', i === reader && !inspector.hidden);
      b.querySelector('strong').textContent = frames[i].op;
      b.querySelector('small').textContent = exit ? 'FILTER_EXIT' : Number(broker.data.temp).toFixed(1) + ' °C';
      b.classList.toggle('exited', exit);
    });
    find('.flow-note').textContent = [
      'Both snapshots include sensor-a/temp at 21.4 °C. Each reader starts at version 1.',
      'Both readers receive the UPSERT for version 2. The reading is 22.0 °C.',
      'The reading falls to 18.6 °C. The filtered subscriber receives REMOVE with FILTER_EXIT. The unfiltered subscriber receives the UPSERT.'
    ][stage];
    find('.flow-open').setAttribute('aria-expanded', !inspector.hidden);
    find('.flow-open').textContent = inspector.hidden ? 'Inspect JSON' : 'Hide JSON';
    find('.codebox span').textContent = names[reader] + ' · ' + frames[reader].sid;
    find('code').textContent = JSON.stringify(frames[reader], null, 2);
  }
  root.querySelectorAll('[data-stage]').forEach(b => b.onclick = () => {
    stage = Number(b.dataset.stage);
    render();
  });
  root.querySelectorAll('[data-reader]').forEach(b => b.onclick = () => {
    reader = Number(b.dataset.reader);
    inspector.hidden = false;
    render();
  });
  find('.flow-open').onclick = () => {
    inspector.hidden = !inspector.hidden;
    render();
  };
  render();
})();
