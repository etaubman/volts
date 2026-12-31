(() => {
  const all = sel => Array.from(document.querySelectorAll(sel));

  const map = document.querySelector('.system-map');
  const routes = {
    publish: [[0,2,4,5], '1 request accepted on the client listener. 2 topic lookup. 3 topic owner commits. The ACK uses rid. Subscriber delivery is a later, independent step.'],
    subscribe: [[0,2,4,5,6], '1 request accepted. 2 topic lookup. 3 snapshot cut recorded. 4 staging scan. 5 SNAPSHOT_END then live delivery queues. A mismatched filter can later emit FILTER_EXIT.'],
    storage: [[2,4,5,7], 'For a journaled write, WRITTEN follows the file write. A strict DURABLE receipt waits for local sync. Checkpoints shorten restart replay.'],
    replica: [[8,3,4,5], 'A follower connects to the primary admin WebSocket for retained changes or a new baseline. Check the follower offset separately from the publisher ACK.']
  };
  const links = [
    ['#examples','Run a client'], ['#console','Console guide'], ['#wire','WebSocket commands'],
    ['#http','HTTP endpoints'], ['#write-path/write-path-socket','Find a topic'],
    ['#write-path/write-path-commit','Follow a commit'], ['#read-path','Inspect delivery'],
    ['#durability','Check durability'], ['#clustering','Check replica status']
  ];
  const nodes = all('[data-component]');
  const panels = all('[data-detail]');
  function inspect(key) {
    nodes.forEach(b => b.setAttribute('aria-pressed', b.dataset.component === key));
    panels.forEach(panel => panel.hidden = panel.dataset.detail !== key);
  }
  panels.forEach(panel => {
    const [href,label] = links[panel.dataset.detail];
    const a = document.createElement('a');
    a.href = href;
    a.textContent = label + ' →';
    panel.append(a);
  });
  nodes.forEach(node => node.onclick = () => inspect(node.dataset.component));
  const modes = all('.map-modes button');
  function trace(button) {
    const [path, text] = routes[button.dataset.route];
    modes.forEach(b => b.setAttribute('aria-pressed', b === button));
    nodes.forEach(node => {
      const i = path.indexOf(Number(node.dataset.component));
      if (i < 0) delete node.dataset.step;
      else node.dataset.step = i + 1;
    });
    map.querySelector('.route-summary').textContent = text;
    inspect(String(path[path.length - 1]));
  }
  modes.forEach(button => button.onclick = () => trace(button));
  trace(modes[0]);
  const points = all('[data-point]'),
    steps = all('.trace-point');
  const back = document.getElementById('earlier'),
    next = document.getElementById('later');
  let cursor = 0;

  function step(n) {
    cursor = n;
    steps.forEach((p, i) => p.hidden = i !== n);
    points.forEach((b, i) => b.setAttribute('aria-pressed', String(i === n)));
    document.getElementById('cut-counter').textContent = (n + 1) + ' / ' + points.length;
    back.disabled = n === 0;
    next.textContent = n === points.length - 1 ? 'Restart ↻' : 'Next step →';
  }
  points.forEach((b, i) => b.onclick = () => step(i));
  step(0);
  back.onclick = () => step(Math.max(0, cursor - 1));
  next.onclick = () => step((cursor + 1) % points.length);
})();
