(() => {
  const $ = s => document.querySelector(s),
    all = s => [...document.querySelectorAll(s)];
  // data-col indexes each measurement's data-values. Column zero is a rate,
  // column one is reserved for delivered throughput, and the remaining
  // columns are latency percentiles. Each selection gets its own scale.
  for (const button of all('.buttonset button')) button.onclick = () => {
    const k = +button.dataset.col,
      rows = all('.measure'),
      vals = rows.map(r => +r.dataset.values.split(" ")[k]);
    all('.buttonset button').forEach(b => b.setAttribute('aria-pressed', String(b === button)));
    $('#plot-name').textContent = k ? 'Delivery latency' : 'Applied publishes';
    $('#plot-unit').textContent = k ? 'Milliseconds · lower is faster' : 'Per second · higher is faster';
    rows.forEach((r, i) => {
      r.querySelector('i').style.width = vals[i] * 100 / Math.max(...vals) + '%';
      r.querySelector('strong').textContent = k ? vals[i].toFixed(3) + ' ms' : Math.round(vals[i]).toLocaleString('en-US')
    })
  };
  document.querySelector('[data-col="3"]').click();
  const frames = all('.shot'),
    modal = $('#screenview'),
    stage = $('.svstage'),
    target = $('.svstage img'),
    zoom = $('#svzoom');
  let i = 0;

  function fit(actual = false) {
    stage.classList.toggle('actual', actual);
    zoom.setAttribute("aria-pressed", String(actual));
    zoom.textContent = actual ? 'Fit' : '1:1';
    stage.scrollTo(0, 0)
  }

  function closeViewer() {
    target.hidden = true;
    target.removeAttribute('src');
    target.alt = '';
  }

  function open(idx) {
    i = (idx + frames.length) % frames.length;
    const el = frames[i],
      im = el.querySelector('img');
    $('#svcount').textContent = (i + 1) + ' / ' + frames.length;
    $('#svtitle').textContent = el.dataset.title;
    target.hidden = false;
    target.src = im.src;
    target.alt = im.alt;
    $('#svfile').href = im.src;
    $('#svfile').download = 'VOLTS-' + el.dataset.name + '-1920x1280.png';
    $('.svfoot').textContent = im.alt;
    fit();
    if (!modal.open) modal.showModal()
  }
  all('[data-show]').forEach(el => el.onclick = () => open(+el.dataset.show));
  $('#svprev').onclick = () => open(i - 1);
  $('#svnext').onclick = () => open(i + 1);
  zoom.onclick = () => fit(!stage.classList.contains('actual'));
  target.onclick = e => {
    if (stage.classList.contains('actual')) return fit();
    // Convert the click to source pixels before changing the layout. The
    // fitted image can have empty space on either axis, so remove the
    // centered margins before reversing the scale and centering the scroll.
    const r = target.getBoundingClientRect(),
      f = Math.min(r.width / 1920, r.height / 1280);
    const u = (e.clientX - r.left - (r.width - 1920 * f) / 2) / f,
      v = (e.clientY - r.top - (r.height - 1280 * f) / 2) / f;
    fit(true);
    stage.scrollTo(u - stage.clientWidth / 2, v - stage.clientHeight / 2);
  };
  // Arrow navigation belongs to the open viewer. Keep the document's search
  // shortcuts from opening a second modal on top of it.
  modal.addEventListener('keydown', e => {
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
      e.preventDefault();
      open(i + (e.key === 'ArrowRight' ? 1 : -1))
    }
    if (e.key === '/' || ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k')) e.preventDefault();
    e.stopPropagation()
  });
  modal.addEventListener('close', closeViewer);
  window.addEventListener('hashchange', () => {
    if (modal.open) modal.close()
  });
})();
document.getElementById("find").addEventListener("keydown", e => {
  if (e.key === "Escape") {
    e.preventDefault();
    e.stopPropagation();
    e.currentTarget.close()
  }
}, true);
