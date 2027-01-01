(() => {
  'use strict';
  const $ = (s, el = document) => el.querySelector(s),
    all = (s, el = document) => Array.from(el.querySelectorAll(s)),
    id = k => document.getElementById(k);
  // The deferred content script provides the chapter catalogue and filter
  // data. Chapters already live in the DOM, so routing and search work offline.
  const {
    pages,
    fixture,
    aliases = {},
    globalNav = {}
  } = window.VOLTS_CONTENT;
  const escape = s => String(s).replace(/[&<>"']/g, a => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;'
  } [a]));
  const blockTags = /^(ADDRESS|ARTICLE|ASIDE|BLOCKQUOTE|DIV|DL|FIELDSET|FIGCAPTION|FIGURE|FOOTER|FORM|H[1-6]|HEADER|LI|MAIN|NAV|OL|P|PRE|SECTION|TABLE|TBODY|TD|TFOOT|TH|THEAD|TR|UL)$/;
  // textContent concatenates adjacent elements. Search snippets need a space
  // between a code token and the next word, and between block siblings.
  function snippetText(root) {
    if (!root) return '';
    const parts = [];
    const walk = (node) => {
      if (node.nodeType === Node.TEXT_NODE) {
        parts.push(node.nodeValue);
        return;
      }
      if (node.nodeType !== Node.ELEMENT_NODE) return;
      const boundary = node.tagName === 'CODE' || node.tagName === 'SMALL' || node.tagName === 'BR' || blockTags.test(node.tagName);
      if (boundary) parts.push(' ');
      for (const child of node.childNodes) walk(child);
      if (boundary) parts.push(' ');
    };
    walk(root);
    return parts.join('').replace(/\s+/g, ' ').trim();
  }
  let timer;

  function tell(s) {
    id('toast').textContent = s;
    clearTimeout(timer);
    timer = setTimeout(() => id('toast').textContent = '', 2200)
  }
  // The lab shares this helper with the code blocks. A local preview can
  // lack clipboard access, so keep a manual copy path and restore focus.
  async function copy(s) {
    try {
      await navigator.clipboard.writeText(s)
    } catch {
      const el = document.createElement('textarea');
      el.style.cssText = 'position:fixed;top:0;left:-9999px';
      el.value = s;
      const a = document.activeElement;
      document.body.append(el);
      el.select();
      let done = false;
      try {
        done = document.execCommand('copy')
      } catch {}
      el.remove();
      a?.focus({
        preventScroll: true
      });
      if (!done) {
        window.prompt('Copy this text', s);
        return
      }
    }
    tell('Copied to clipboard')
  }
  window.guide = {
    copy
  };
  document.addEventListener('click', e => {
    const el = e.target.closest('button');
    if (!el) return;

    if (el.matches('button.copy')) copy(el.closest('.codebox').querySelector('code').textContent);
  });
  const board = $('.filter-slot');
  board.innerHTML = `<div class="fg-controls"><label>Site<select id="fg-region"><option value="hall-a">hall-a</option><option value="hall-b">hall-b</option><option value="">All sites</option></select></label>
<label>Status<select id="fg-status"><option>ONLINE</option><option>STALE</option><option>OFFLINE</option><option value="">All statuses</option></select></label>
<label>Minimum value<select id="fg-min"><option value="0">Any</option><option value="1">1</option><option value="10000">10,000</option><option value="50000">50,000</option><option value="60000">60,000</option></select></label>
<button class="btn" id="fg-reset">Reset</button></div>
<div class="fg-predicate"><span><b id="fg-count"></b> match</span><code id="fg-expr"></code></div>
<div class="fg-grid"></div>
<div class="codebox"><div><span>SUBSCRIBE · JSON</span><button class="copy">Copy</button></div><pre tabindex="0"><code id="fg-json"></code></pre></div>`;
  const reg = id('fg-region'),
    st = id('fg-status'),
    min = id('fg-min');

  /**
   * Generate the request and preview the same conditions over the local
   * fixture. Keep the expression and row comparisons in sync when adding a
   * control. Clearing all conditions should omit the optional where field.
   */
  function predicate() {
    const expr = [reg.value && "/site = '" + reg.value + "'", st.value && "/status = '" + st.value + "'", +min.value > 0 && '/threshold >= ' + min.value].filter(Boolean).join(' AND ');
    id('fg-expr').textContent = expr || 'All records · where omitted';
    const cmd = {
      op: 'SUBSCRIBE',
      rid: 'filter-read',
      sid: 'guide-filter-1',
      topic: 'guide.sensors',
      mode: 'snapshot_live'
    };
    if (expr) cmd.where = expr;
    id('fg-json').textContent = JSON.stringify(cmd, null, 2);
    let count = 0;
    $('.fg-grid').innerHTML = '<table><thead><tr><th>Key</th><th>Sensor</th><th>Site</th><th>Status</th><th>Value</th><th>Result</th></tr></thead><tbody>' + fixture.map(r => {
      let match = (!reg.value || reg.value === r.site) && (!st.value || st.value === r.status) && +min.value <= r.value;
      if (match) count++;
      return '<tr class="' + (match ? 'yes' : 'no') + '">' + [r.key, r.sensor, r.site, r.status, r.value.toLocaleString('en-GB'), match ? '✓ In' : '– Out'].map(v => '<td>' + v + '</td>').join('') + '</tr>'
    }).join('') + '</tbody></table>';
    id('fg-count').textContent = count + ' / ' + fixture.length
  }
  board.onchange = predicate;
  id('fg-reset').onclick = () => {
    [reg, st, min].forEach(c => c.selectedIndex = 0);
    predicate()
  };
  predicate();
  id('errq').oninput = e => {
    let q = e.target.value.toLowerCase().trim(),
      n = 0;
    all('.erritem').forEach(b => {
      const match = b.textContent.toLowerCase().includes(q);
      b.hidden = !match;
      if (match) n++
    });
    id('errcount').textContent = n + ' results'
  };
  const rail = $('.rail'),
    menu = $('.mobilemenu');

  function navGroupKey(group) {
    return 'volts-guide-nav-' + ($('button.menu-toggle', group)?.dataset.navGroup || 'default');
  }

  function syncMenuGroups(activeKey) {
    all('.menu-group', rail).forEach(group => {
      const toggle = $('button.menu-toggle', group);
      const panel = $('.menu-panel', group);
      if (!toggle || !panel) return;
      const hasActive = !!$(`a[data-nav="${activeKey}"]`, panel);
      let open = true;
      if (hasActive) open = true;
      else {
        try {
          const stored = localStorage.getItem(navGroupKey(group));
          if (stored === '0') open = false;
          else if (stored === '1') open = true;
        } catch {}
      }
      toggle.setAttribute('aria-expanded', open);
      panel.hidden = !open;
    });
  }

  all('.menu-toggle', rail).forEach(btn => {
    btn.onclick = () => {
      const group = btn.closest('.menu-group');
      const panel = $('.menu-panel', group);
      const open = btn.getAttribute('aria-expanded') !== 'true';
      btn.setAttribute('aria-expanded', open);
      panel.hidden = !open;
      try {
        localStorage.setItem(navGroupKey(group), open ? '1' : '0');
      } catch {}
    };
  });

  function toggleMenu(show, restoreFocus = true) {
    document.body.classList.toggle('menu-open', show);
    id('veil').hidden = !show;
    menu.setAttribute('aria-expanded', show);
    if (show) {
      const current = $('.globalnav a[aria-current=page]')
        || $('aside.rail nav a[aria-current=page]')
        || $('aside.rail nav a[data-nav]');
      current?.focus();
    } else if (restoreFocus) {
      menu.focus();
    }
  }
  menu.onclick = () => toggleMenu(!document.body.classList.contains('menu-open'));
  id('veil').onclick = () => toggleMenu(false);
  const theme = id('theme');

  function setTheme(v) {
    let dark = v === 'dark';
    document.documentElement.dataset.theme = dark ? 'dark' : 'light';
    theme.title = theme.ariaLabel = dark ? 'Switch to light mode' : 'Switch to dark mode';
    theme.textContent = dark ? '☼' : '☾';
    try {
      localStorage.setItem('volts-guide-appearance', v)
    } catch {}
  }
  let t = 'dark';
  try {
    t = localStorage.getItem('volts-guide-appearance') || 'dark'
  } catch {}
  setTheme(t);
  theme.onclick = () => setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');
  let key = 'home',
    toc = [],
    queued = false;

  let observer = null;

  function headingLabel(heading) {
    return heading.childNodes[0]?.textContent?.trim() || heading.textContent.trim();
  }

  function buildToc(section) {
    let aside = $('.toc', section);
    if (!aside && section.dataset.key !== 'home') {
      aside = document.createElement('aside');
      aside.className = 'toc';
      section.append(aside);
    }
    if (!aside) return;
    const headings = all('.prose h2, .prose h3', section).filter((heading) => {
      if (heading.closest('[hidden]')) return false;
      if (section.dataset.key === 'examples' && heading.closest('.recipe:not(.is-current)')) return false;
      return true;
    });
    const print = $('.print-current', aside);
    aside.replaceChildren();
    const caps = document.createElement('div');
    caps.className = 'caps';
    caps.textContent = 'On this page';
    aside.append(caps);
    for (const heading of headings) {
      if (!heading.id) {
        const apiId = heading.closest('[data-api-id]')?.dataset.apiId;
        heading.id = apiId
          ? 'toc-' + apiId.replaceAll('.', '-')
          : headingLabel(heading).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') + '-' + headings.indexOf(heading);
      }
      const link = document.createElement('a');
      link.href = '#' + section.dataset.key + '/' + heading.id;
      link.textContent = headingLabel(heading);
      if (heading.tagName === 'H3') link.className = 'toc-h3';
      aside.append(link);
    }
    if (print) {
      aside.append(document.createElement('hr'));
      aside.append(print);
    }
  }

  function markHere(link) {
    for (const a of toc) a.classList.toggle('here', a === link);
    if (link) link.setAttribute('aria-current', 'location');
    for (const a of toc) if (a !== link) a.removeAttribute('aria-current');
  }

  function spy() {
    if (observer) observer.disconnect();
    if (!toc.length) return;
    if (key === 'examples') {
      const current = toc.find((a) => a.hash.endsWith('/' + ($('.recipe.is-current h2')?.id || ''))) || toc[0];
      markHere(current);
      return;
    }
    const visible = new Map();
    observer = new IntersectionObserver((entries) => {
      for (const entry of entries) visible.set(entry.target.id, entry.isIntersecting);
      const current = toc.find((a) => visible.get(a.hash.split('/')[1])) || toc[0];
      markHere(current);
    }, { rootMargin: '-90px 0px -45% 0px', threshold: [0, 0.1, 1] });
    for (const a of toc) {
      const heading = id(a.hash.split('/')[1]);
      if (heading && !heading.closest('[hidden]') && heading.offsetParent !== null) observer.observe(heading);
    }
  }

  // Each recipe heading has a stable fragment that selects a language and
  // task together. The first recipe in each language is its fallback.
  const recipes = all('#page-examples .recipe');

  function resolveExample(fragment) {
    if (!fragment) return recipes[0];
    const direct = recipes.find(r => $('h2', r).id === fragment);
    if (direct) return direct;
    const mapped = aliases['examples/' + fragment] || aliases[fragment];
    if (mapped) {
      const id = mapped.includes('/') ? mapped.split('/')[1] : mapped;
      const aliased = recipes.find(r => $('h2', r).id === id);
      if (aliased) return aliased;
    }
    const language = fragment.split('-')[0];
    return recipes.find(r => r.dataset.language === language) || null;
  }

  function showExample(fragment) {
    const active = resolveExample(fragment);
    if (!active) return false;
    const { language, task, tools } = active.dataset;
    // Preserve the current task across languages when the target SDK offers
    // it. Updating a Map entry keeps the language picker in document order.
    const choices = new Map();
    for (const recipe of recipes) {
      recipe.classList.toggle('is-current', recipe === active);
      const lang = recipe.dataset.language;
      if (!choices.has(lang) || recipe.dataset.task === task) choices.set(lang, recipe);
    }
    function option(recipe, label, selected) {
      const a = document.createElement('a');
      a.href = '#examples/' + $('h2', recipe).id;
      a.textContent = label;
      if (selected) a.setAttribute('aria-current', 'true');
      return a;
    }
    $('#page-examples .languages').replaceChildren(...Array.from(choices, ([lang, recipe]) =>
      option(recipe, recipe.dataset.label, lang === language)));
    $('#page-examples .tasks').replaceChildren(...recipes.filter(r => r.dataset.language === language)
      .map(r => option(r, r.dataset.title, r === active)));
    all('.nav-examples a').forEach(a => {
      if (a.getAttribute('href') === '#examples/' + language + '-readings') a.setAttribute('aria-current', 'true');
      else a.removeAttribute('aria-current');
    });
    $('.example-setup summary').textContent = 'Setup · Linux, Bash, Rustup and a C compiler. ' + tools;
    document.title = active.dataset.label + ' · ' + active.dataset.title + ' · Volts';
    return true;
  }

  /**
   * Resolve #chapter or #chapter/heading against the current document.
   * Reveal the containing chapter before measuring or focusing its target.
   * Initial layout and font adjustments should leave keyboard focus alone.
   */
  function canonicalHash(raw) {
    if (!raw) return '';
    if (aliases[raw]) return aliases[raw];
    const [chapter, fragment] = raw.split('/');
    if (aliases[chapter] && !fragment) return aliases[chapter];
    if (fragment && aliases[chapter + '/' + fragment]) return aliases[chapter + '/' + fragment];
    if (chapter === 'examples' && fragment) {
      const recipe = resolveExample(fragment);
      if (recipe && $('h2', recipe).id !== fragment) return 'examples/' + $('h2', recipe).id;
    }
    return raw;
  }

  const loadedScripts = new Set();
  function loadScript(src) {
    if (loadedScripts.has(src)) return Promise.resolve();
    loadedScripts.add(src);
    return new Promise((resolve, reject) => {
      const el = document.createElement('script');
      el.src = src;
      el.onload = resolve;
      el.onerror = reject;
      document.body.append(el);
    });
  }

  async function ensureChapterAssets(chapter) {
    if (chapter === 'api') {
      const mount = id('api-mount');
      if (mount && !mount.dataset.ready) {
        mount.innerHTML = await fetch('api-body.html').then((r) => r.text());
        mount.dataset.ready = '1';
      }
    }
    if (chapter === 'lab') {
      await loadScript('js/lab-trace.js');
      await loadScript('js/message-lab.js');
    }
    if (chapter === 'architecture' || chapter === 'read-path') await loadScript('js/architecture.js');
    if (chapter === 'screens') await loadScript('js/viewer.js');
    if (chapter === 'performance') await loadScript('js/performance.js');
    if (chapter === 'roadmap') await loadScript('js/roadmap.js');
  }

  async function route(first = false) {
    let raw = location.hash.slice(1);
    const canonical = canonicalHash(raw);
    if (canonical && canonical !== raw) {
      history.replaceState(null, '', '#' + canonical);
      raw = canonical;
    }
    let [k, fragment] = raw.split('/');
    if (k === 'main') {
      id('main').focus();
      return
    }
    if (k.startsWith('page-')) k = k.slice(5);
    if (k === 'sources') k = 'about';
    if (/^home-(install|broker|pubsub|reference|what|why|when|when-not|get-started)(-heading)?$/.test(k)) {
      fragment = k;
      k = 'home';
    }
    const unknown = Boolean(k) && !Object.hasOwn(pages, k);
    if (!k) k = 'home';
    if (unknown) k = 'missing';
    key = k;
    const section = id('page-' + k) || id('page-missing');
    all('.page, .recovery').forEach(el => el.hidden = el !== section);
    document.body.dataset.page = k;
    await ensureChapterAssets(k);
    all('a[data-nav]').forEach(a => {
      if (a.dataset.nav === k) a.setAttribute('aria-current', 'page');
      else a.removeAttribute('aria-current')
    });
    const group = pages[k]?.[0];
    const currentGlobal = globalNav[group] || (k === 'home' ? 'quickstart' : '');
    all('a[data-global-nav]').forEach(a => {
      const match = currentGlobal && currentGlobal === a.dataset.globalNav;
      if (match) a.setAttribute('aria-current', 'page');
      else a.removeAttribute('aria-current');
    });
    syncMenuGroups(k);
    document.title = k === 'home' ? 'Volts · Developer guide' : ($('h1', section)?.textContent || 'Guide') + ' · Volts';
    if (k === 'examples') {
      if (!showExample(fragment) && fragment) {
        history.replaceState(null, '', '#missing');
        return route(first);
      }
    } else all('.nav-examples a').forEach(a => a.removeAttribute('aria-current'));
    const nav = $('aside.rail nav');
    const link = nav && $('[data-nav][aria-current="page"]', nav);
    if (link && nav && (link.offsetTop - nav.scrollTop < 15 || link.offsetTop - nav.scrollTop > nav.clientHeight - 52)) {
      nav.scrollTop = link.offsetTop - nav.clientHeight * .42;
    }
    const target = fragment && id(fragment) && section.contains(id(fragment)) ? id(fragment) : null;
    if (!first) {
      let focus = target || $('h1', section);
      focus.setAttribute('tabindex', '-1');
      focus.focus({
        preventScroll: true
      })
    }
    if (k === 'examples') window.scrollTo(0, 0);
    else if (target) target.scrollIntoView({
      block: 'start'
    });
    else window.scrollTo(0, 0);
    buildToc(section);
    toc = all('.toc a[href*="/"]', section);
    spy();
  }
  window.addEventListener('hashchange', () => { route(); });
  if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
  document.addEventListener('click', e => {
    const a = e.target.closest('a[href^="#"]');
    if (!a || e.ctrlKey || e.metaKey) return;
    toggleMenu(false, false);
    // A repeated link has no hashchange event. Treat it as an explicit
    // request to return to the same heading after the reader has scrolled.
    if (a.hash === location.hash) {
      e.preventDefault();
      route()
    }
  });
  const dialog = id('find'),
    q = id('q'),
    results = id('results'),
    printer = id('printer'),
    entries = [];

  all('.erritem').forEach((item) => {
    const code = item.querySelector('code')?.textContent?.trim();
    if (code && !item.id) item.id = 'err-' + code;
  });
  const changelogPre = $('#page-changelog pre.license');
  if (changelogPre && !changelogPre.dataset.headed) {
    changelogPre.dataset.headed = '1';
  }

  const surfaceEl = id('find-surface');
  const languageEl = id('find-language');

  function surfaceOf(k) {
    if (['api', 'wire', 'http', 'errors', 'query-builders', 'binary', 'sdks'].includes(k)) return k === 'errors' ? 'errors' : 'api';
    if (['guides', 'publishing', 'subscriptions', 'filters', 'query', 'views', 'queues', 'reconnect', 'durability', 'clustering', 'examples', 'tools'].includes(k)) return 'guides';
    if (['architecture', 'architecture-detail', 'write-path', 'read-path', 'latency', 'guarantees', 'recovery'].includes(k)) return 'architecture';
    if (['configuration', 'sizing', 'monitoring', 'incidents', 'console', 'screens', 'performance', 'roadmap', 'changelog', 'about'].includes(k)) return 'operations';
    return 'guides';
  }

  // Build once on first search. Index chapter headings, API members, error
  // codes, flags and changelog headings so an exact symbol reaches its entry.
  // The API body stays deferred until the chapter or the first search.
  async function apiSearchRoot() {
    const mount = id('api-mount');
    if (mount?.dataset.ready) return mount;
    const html = await fetch('api-body.html').then((r) => r.text());
    return new DOMParser().parseFromString(html, 'text/html');
  }

  async function index() {
    const apiRoot = await apiSearchRoot();
    for (const [k, [group, symbol, label]] of Object.entries(pages)) {
      const page = id('page-' + k);
      const title = k === 'home' ? 'What is Volts?' : $('h1', page).textContent;
      entries.push({
        k,
        group,
        title,
        label,
        hash: '#' + k,
        body: snippetText($('.lead', page) || $('.product-lead', page)) || 'Keyed documents and live subscriptions',
        page: true,
        surface: surfaceOf(k),
        language: '',
        kind: 'page'
      });
      for (let h of all('.prose h2, .prose h3', page)) {
        let body = '',
          node = h.nextElementSibling;
        while (node && node.tagName !== 'H2' && node.tagName !== 'H3') {
          if (k === 'examples' && node.classList.contains('codebox')) break;
          if (!node.classList.contains('licences-slot') && !node.querySelector('.license')) body += ' ' + snippetText(node);
          node = node.nextElementSibling
        }
        const recipe = h.closest('.recipe');
        entries.push({
          k,
          group: label,
          title: snippetText(h).replace(/\s*#$/, ''),
          label: k === 'examples' && recipe ? recipe.dataset.task : '',
          hash: '#' + k + '/' + h.id,
          body: (body + (h.id === 'clustering-rehearse-a-planned-promotion' ? ' promotion path guarded runbook' : '')).replace(/\s+/g, ' ').trim(),
          surface: surfaceOf(k),
          language: recipe?.dataset.language || '',
          kind: h.id.includes('rehearse-a-planned-promotion') ? 'runbook' : 'heading',
          runbook: /rehearse-a-planned-promotion|clustering-/.test(h.id)
        });
      }
      const apiScope = k === 'api' ? apiRoot : page;
      for (const article of all('[data-api-id]', apiScope)) {
        const apiId = article.dataset.apiId;
        const name = snippetText(article.querySelector('.api-name')) || apiId;
        const parts = apiId.split('.');
        entries.push({
          k,
          group: label,
          title: name,
          label: apiId,
          hash: '#api/' + article.id,
          body: snippetText(article),
          surface: 'api',
          language: parts.includes('typescript') ? 'typescript' : parts.includes('rust') ? 'rust' : parts.includes('python') ? 'python' : '',
          kind: 'api',
          symbol: name.toLowerCase(),
          owner: parts.length > 2 ? parts.slice(0, -1).join('.') : parts[0]
        });
      }
      for (const item of all('.erritem', page)) {
        const code = item.querySelector('code')?.textContent?.trim();
        if (!code) continue;
        entries.push({
          k,
          group: label,
          title: code,
          label: 'error',
          hash: '#errors/' + item.id,
          body: snippetText(item),
          surface: 'errors',
          language: '',
          kind: 'error',
          symbol: code.toLowerCase()
        });
      }
    }
    const notes = changelogPre?.textContent || '';
    for (const line of notes.split('\n')) {
      const heading = line.match(/^##\s+(.+)/);
      if (!heading) continue;
      const slug = heading[1].toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
      entries.push({
        k: 'changelog',
        group: 'Changelog',
        title: heading[1],
        label: 'changelog',
        hash: '#changelog',
        body: heading[1],
        surface: 'operations',
        language: '',
        kind: 'changelog',
        symbol: slug
      });
    }
    for (let item of entries) {
      item.i = (item.title + ' ' + item.label + ' ' + item.body + ' ' + (item.symbol || '') + ' ' + (item.owner || '')).toLowerCase()
    }
  }

  function search() {
    const s = q.value.toLowerCase().trim(),
      terms = s.split(/\s+/).filter(Boolean);
    const surface = surfaceEl?.value || '';
    const language = languageEl?.value || '';
    const pool = entries.filter((a) => (!surface || a.surface === surface) && (!language || a.language === language));
    const rows = (s ? pool.filter(a => terms.every(v => a.i.includes(v))).map(a => {
      let title = (a.title + ' ' + a.label).toLowerCase();
      const symbol = (a.symbol || a.title).toLowerCase();
      let score = (title.includes(s) ? 100 : 0) + (a.title.toLowerCase().startsWith(s) ? 25 : 0) + (a.page ? 5 : 0) + terms.filter(v => title.includes(v)).length * 12 + (a.body.toLowerCase().includes(s) ? 4 : 0);
      if (symbol === s || a.title.toLowerCase() === s) score += 1000;
      if (a.owner && (a.owner + '.' + symbol === s || a.label.toLowerCase() === s)) score += 1200;
      if (a.kind === 'api' || a.kind === 'error') score += 80;
      if (a.runbook && /promot/.test(s)) score += 400;
      if (a.k === 'use-replication' && /promot/.test(s)) score -= 200;
      if (a.kind === 'runbook') score += 40;
      return { ...a, score };
    }).sort((a, b) => b.score - a.score) : pool.filter(a => a.page && ['architecture', 'quickstart', 'lab', 'read-path', 'screens', 'performance', 'incidents'].includes(a.k))).slice(0, 35);
    results.innerHTML = rows.map(r => {
      const low = r.body.toLowerCase(),
        pos = s ? low.indexOf(s) : -1,
        start = pos < 50 ? 0 : pos - 45;
      const b = r.body.slice(start, start + 155);
      // Find matches in plain text. Escaping first would shift the offsets
      // for characters such as ampersands and split the highlighted word.
      let bit = escape(b);
      if (pos >= 0) bit = escape(b.slice(0, pos - start)) + '<mark>' + escape(b.slice(pos - start, pos - start + s.length)) + '</mark>' + escape(b.slice(pos - start + s.length));
      return '<a class="result" href="' + r.hash + '"><small>' + escape(r.group) + (r.kind === 'api' || r.kind === 'error' ? ' · ' + escape(r.label) : '') + '</small><b>' + escape(r.title) + '</b><span>' + (start ? '…' : '') + bit + '</span></a>'
    }).join('') || '<p class="nohits">No matching chapters. Try a shorter term such as “cursor” or “snapshot”.</p>';
    results.scrollTop = 0;
  }

  async function showFind() {
    toggleMenu(false);
    q.value = '';
    dialog.showModal();
    q.focus();
    if (!entries.length) await index();
    search();
  }
  id('search').onclick = showFind;
  q.oninput = search;
  if (surfaceEl) surfaceEl.onchange = search;
  if (languageEl) languageEl.onchange = search;
  results.onclick = e => {
    if (e.target.closest('a')) dialog.close()
  };
  dialog.onkeydown = e => {
    let a = all('.result'),
      i = a.indexOf(document.activeElement);
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      if (e.key === 'ArrowUp' && i === 0) q.focus();
      else a[i < 0 ? (e.key === 'ArrowUp' ? a.length - 1 : 0) : (i + (e.key === 'ArrowDown' ? 1 : -1) + a.length) % a.length]?.focus()
    } else if (e.key === 'Enter' && e.target === q) {
      e.preventDefault();
      a[0]?.click()
    }
  };
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape' && document.body.classList.contains('menu-open')) {
      toggleMenu(false);
    }
    if (e.key === 'Escape' && dialog.open) {
      dialog.close();
    }
    if (dialog.open && (e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'c') {
      const link = results.querySelector('.result:focus, .result');
      if (link) {
        e.preventDefault();
        copy(location.origin + location.pathname + link.getAttribute('href'));
      }
      return;
    }
    if (dialog.open || printer.open || e.altKey || e.target.closest('input,select,textarea,[contenteditable=true]')) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k' || e.key === '/') {
      e.preventDefault();
      showFind()
    }
  });
  all('dialog').forEach(el => {
    el.onclick = e => {
      if (e.target === el || e.target.closest('.dismiss')) el.close()
    }
  });
  id('print').onclick = () => printer.showModal();
  all('[data-sdk-tab]').forEach((button) => {
    button.onclick = () => {
      const name = button.dataset.sdkTab;
      all('[data-sdk-tab]').forEach((tab) => tab.setAttribute('aria-selected', String(tab === button)));
      all('[data-sdk-panel]').forEach((panel) => { panel.hidden = panel.dataset.sdkPanel !== name; });
    };
  });

  let printRestore = null;
  async function print(allChapters) {
    printer.close();
    if (allChapters) await ensureChapterAssets('api');
    printRestore = {
      tab: $('[data-sdk-tab][aria-selected="true"]')?.dataset.sdkTab,
      recipe: $('.recipe.is-current h2')?.id
    };
    document.body.classList.toggle('entire', allChapters);
    document.body.classList.add('printing');
    all('details').forEach((el) => {
      if (!el.open) {
        el.dataset.printOpened = '1';
        el.open = true;
      }
    });
    window.print()
  }
  id('printall').onclick = () => print(true);
  all('.print-current').forEach(b => b.onclick = () => print(false));
  window.addEventListener('afterprint', () => {
    document.body.classList.remove('entire', 'printing');
    all('details[data-print-opened]').forEach((el) => {
      el.open = false;
      delete el.dataset.printOpened;
    });
    if (printRestore?.tab) {
      const tab = $(`[data-sdk-tab="${printRestore.tab}"]`);
      tab?.click();
    }
    if (printRestore?.recipe && key === 'examples') showExample(printRestore.recipe);
    printRestore = null;
  });
  route(true);
  // A font swap can reflow earlier paragraphs. Realign deep links once the
  // final line heights are known, using the hash that is current at that time.
  document.fonts.ready.then(() => {
    if (location.hash.includes('/')) route(true)
  });
})();
