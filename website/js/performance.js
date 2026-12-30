(() => {
  'use strict';
  // The readable table is also the chart's source, including when served from a subpath.
  const points = Array.from(document.querySelectorAll('#scaling-points tbody tr'), tr => {
    const [n, median, range, tail, budget] = Array.from(tr.cells, cell => cell.textContent);
    return { n: +n, median: +median, range, tail: +tail, budget: +budget };
  });
  const chart = document.getElementById('delivery-curve');
  const plot = chart.querySelector('.curve-plot');
  const controls = chart.querySelector('.curve-controls');
  let selected = points.at(-1);
  function draw() {
    const width = plot.clientWidth;
    if (!width) return;
    const x = p => 40 + (p.n - 1) * (width - 62) / 9;
    const y = v => 200 - v * .43;
    const line = field => points.map(p => x(p) + ',' + y(p[field])).join(' ');
    const grid = [0,100,200,300,400].map(v =>
      `<path class="curve-grid" d="M36 ${y(v)} H${width - 10}"/><text x="29" y="${y(v) + 4}" text-anchor="end">${v}</text>`);
    const dots = points.map(p =>
      `<g data-count="${p.n}"><circle class="curve-dot" cx="${x(p)}" cy="${y(p.median)}" r="${p === selected ? 6 : 4}"/>
        <circle fill="transparent" cx="${x(p)}" cy="${y(p.median)}" r="13"/>
        <text text-anchor="middle" x="${x(p)}" y="221">${p.n}</text></g>`);
    plot.innerHTML = `<svg width="100%" height="246" viewBox="0 0 ${width} 246">
      ${grid.join('')}<text x="10" y="12">µs</text>
      <path class="curve-marker" d="M${x(selected)} 20V200"/>
      <polyline class="curve-cap" points="${line('budget')}"/>
      <polyline class="curve-result" points="${line('median')}"/>
      ${dots.join('')}<text x="${width/2}" y="244" text-anchor="middle">Subscribers</text>
      <text class="curve-label" text-anchor="middle" x="${x(selected)}" y="${y(selected.median)+23}">${selected.median}</text>
    </svg>`;
  }
  function select(p) {
    selected = p;
    for (const b of controls.children) b.setAttribute('aria-pressed', Number(b.dataset.count) === p.n);
    chart.querySelector('.curve-inspect').innerHTML =
      `<strong>${p.median} µs p99</strong><span>${p.range} µs ${p.range.includes('–') ? 'across' : 'in all'} 3 runs</span><span>${p.tail} µs p99.9</span><span>${p.budget} µs limit</span>`;
    draw();
  }
  for (const p of points) {
    const btn = document.createElement('button');
    btn.textContent = p.n;
    btn.setAttribute('aria-label', p.n + (p.n === 1 ? ' subscriber' : ' subscribers'));
    btn.dataset.count = p.n;
    btn.onclick = () => select(p);
    controls.append(btn);
  }
  plot.onclick = e => {
    const dot = e.target.closest('[data-count]');
    if (dot) select(points.find(p => p.n === +dot.dataset.count));
  };
  new ResizeObserver(draw).observe(plot);
  select(selected);

  const groups = document.getElementById('core-groups');
  const modes = document.querySelectorAll('[data-placement]');
  const box = document.getElementById('cpu-command');
  const hint = document.getElementById('placement-status');
  const bands = document.getElementById('cpu-bands');
  const code = box.querySelector('code');
  const baseline = code.textContent;
  let mode = 'open';
  function configure() {
    const split = mode === 'split';
    const sets = groups.value.trim().split(/\s+/);
    const allowed = sets.flatMap(s => s.split(','));
    const valid = sets.length >= 2 && allowed.every(s => /^(0|[1-9]\d{0,4})$/.test(s))
      && new Set(allowed).size === allowed.length;
    modes.forEach(b => b.setAttribute('aria-pressed', b.dataset.placement === mode));
    bands.replaceChildren();
    box.hidden = split && !valid;
    groups.setAttribute('aria-invalid', box.hidden);
    if (box.hidden) {
      hint.textContent = 'Paste two or more groups of unique CPU IDs, for example 0,1 2,3. Use only CPUs the detector lists.';
      code.textContent = '';
      return;
    }
    let command = baseline;
    let message = 'Unpinned control · five workers per process';
    if (split) {
      const mid = Math.ceil(sets.length / 2);
      const broker = sets.slice(0,mid).join(',');
      const client = sets.slice(mid).join(',');
      // Only validated decimal IDs reach the copyable command.
      command = command.replace('target/release/volts_stress_bench',
        `BROKER_CPUS=${broker} PUBLISHER_CPUS=${client} VOLTS_BENCH_CLIENT_CPUS=${client} \\\ntaskset -c ${client} target/release/volts_stress_bench`);
      message = `Broker · ${mid} groups / Client · ${sets.length-mid} groups`;
      if (Math.min(broker.split(',').length,client.split(',').length) < 5)
        message += ' · Fewer than five CPUs on one side. Lower both worker counts for the control and trial.';
      sets.forEach((s,i) => {
        const chip = document.createElement('span');
        if (i >= mid) chip.className = 'client';
        chip.textContent = (i < mid ? 'B ' : 'C ') + s;
        bands.append(chip);
      });
    } else if (mode === 'owner') {
      command = command.replace('VOLTS_TOPIC_OWNER_SPIN_US', 'VOLTS_TOPIC_OWNER_PIN=1 VOLTS_TOPIC_OWNER_SPIN_US');
      message = 'Pin topic owners only · broker and client retain the inherited CPU mask';
    }
    hint.textContent = message;
    code.textContent = command;
  }
  modes.forEach(b => b.onclick = () => { mode = b.dataset.placement; configure(); });
  groups.oninput = configure;
  configure();
})();
