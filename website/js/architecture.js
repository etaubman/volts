(() => {
  const all = sel => Array.from(document.querySelectorAll(sel));
  // Match controls to panels by document order. When editing the diagram,
  // move a component and its detail together. The trace below uses the same
  // ordering convention for its clickable points and explanations.
  const nodes = all('[data-component]');
  const panels = all('[data-detail]');
  nodes.forEach((node, index) => node.addEventListener('click', () => {
    nodes.forEach((b, i) => b.setAttribute('aria-pressed', String(i === index)));
    panels.forEach((panel, i) => panel.hidden = i !== index);
  }));
  const points = all('[data-point]'),
    steps = all('.trace-point');
  const back = document.getElementById('earlier'),
    next = document.getElementById('later');
  let cursor = 0;

  function step(n) {
    cursor = n;
    steps.forEach((p, i) => p.hidden = n !== i);
    points.forEach((b, i) => b.setAttribute('aria-pressed', String(i === n)));
    document.getElementById('cut-counter').textContent = (n + 1) + ' / ' + points.length;
    back.disabled = n === 0;
    next.textContent = n === points.length - 1 ? 'Restart ↻' : 'Next step →';
  }
  points.forEach((b, i) => b.onclick = () => step(i));
  back.onclick = () => step(Math.max(0, cursor - 1));
  next.onclick = () => step((cursor + 1) % points.length);
})();
