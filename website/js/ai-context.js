// Copy Markdown for the current page or example. The full export is fetched
// only when the visitor asks for it. The prompt and share link use the public
// URL so they work outside a local preview.
(() => {
  'use strict';
  const BASE = 'https://volts.ethantaubman.com/';
  const FULL = BASE + 'llms-full.txt';
  const PROMPT = 'Read the Volts developer guide at ' + FULL + ' (a Markdown export of ' + BASE + '). ' +
    'Use it as the reference for Volts commands, message formats, configuration, durability and operations. ' +
    'Ask what I need to run or integrate, then give steps, commands and examples from the guide. Mark opt-in or unqualified features as such.';

  const dialog = document.getElementById('ai-dialog');
  if (!dialog) return;
  const $ = (s) => dialog.querySelector(s);
  const promptBox = $('#ai-prompt');
  const sizeNote = $('#ai-size');
  const pageScope = $('#ai-page-scope');
  const status = $('#ai-status');
  let guideText = null;
  let guidePromise = null;
  let opener = null;
  let statusTimer;

  promptBox.textContent = PROMPT;

  function say(msg) {
    status.textContent = msg;
    clearTimeout(statusTimer);
    statusTimer = setTimeout(() => { status.textContent = ''; }, 2600);
  }

  async function copyText(text) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch (e) {
      const el = document.createElement('textarea');
      el.style.cssText = 'position:fixed;top:0;left:-9999px';
      el.value = text;
      const active = document.activeElement;
      document.body.append(el);
      el.select();
      let ok = false;
      try { ok = document.execCommand('copy'); } catch (_) {}
      el.remove();
      if (active && active.focus) active.focus({ preventScroll: true });
      return ok;
    }
  }

  function loadGuide() {
    if (guideText !== null) return Promise.resolve(guideText);
    if (!guidePromise) {
      guidePromise = fetch('llms-full.txt', { credentials: 'omit' })
        .then((r) => { if (!r.ok) throw new Error('HTTP ' + r.status); return r.text(); })
        .then((t) => { guideText = t; showSize(t); return t; })
        .catch((e) => { guidePromise = null; throw e; });
    }
    return guidePromise;
  }

  function showSize(t) {
    const kb = new Blob([t]).size / 1024;
    const tokens = Math.round(t.length / 4 / 1000);
    sizeNote.textContent = 'Full guide: ' + Math.round(kb) + ' KB of Markdown, roughly ' + tokens + 'k tokens.';
  }

  function flash(btn, label) {
    const old = btn.dataset.label || btn.textContent;
    btn.dataset.label = old;
    btn.textContent = label;
    btn.classList.add('ai-done');
    clearTimeout(btn._t);
    btn._t = setTimeout(() => { btn.textContent = old; btn.classList.remove('ai-done'); }, 1800);
  }

  function absHref(href) {
    if (!href) return BASE;
    if (/^https?:/i.test(href) || href.startsWith('mailto:')) return href;
    if (href.startsWith('#')) return BASE + href;
    return new URL(href, BASE).href;
  }

  function inline(node) {
    if (node.nodeType === Node.TEXT_NODE) return node.textContent.replace(/\s+/g, ' ');
    if (node.nodeType !== Node.ELEMENT_NODE) return '';
    if (node.matches('button, .copy, .anchor, .codebox-actions, script, style, svg')) return '';
    if (node.tagName === 'BR') return '\n';
    if (node.tagName === 'CODE') return '`' + node.textContent + '`';
    if (node.tagName === 'A') return '[' + children(node).trim() + '](' + absHref(node.getAttribute('href')) + ')';
    if (node.tagName === 'STRONG' || node.tagName === 'B') return '**' + children(node).trim() + '**';
    return children(node);
  }

  function children(node) {
    return Array.from(node.childNodes).map(inline).join('');
  }

  function tableMarkdown(table) {
    const rows = Array.from(table.querySelectorAll('tr')).map((tr) =>
      Array.from(tr.children).map((cell) => children(cell).trim().replace(/\|/g, '\\|')));
    if (!rows.length) return '';
    const width = Math.max(...rows.map((row) => row.length));
    const pad = (row) => Array.from({ length: width }, (_, i) => row[i] || '');
    const head = pad(rows[0]);
    return ['| ' + head.join(' | ') + ' |', '| ' + head.map(() => '---').join(' | ') + ' |']
      .concat(rows.slice(1).map((row) => '| ' + pad(row).join(' | ') + ' |'))
      .join('\n');
  }

  function blockMarkdown(node, out) {
    if (node.nodeType === Node.TEXT_NODE) {
      const text = node.textContent.trim();
      if (text) out.push(text);
      return;
    }
    if (node.nodeType !== Node.ELEMENT_NODE) return;
    if (node.matches('button, .copy, .anchor, nav, aside.toc, .pager, script, style, svg, .example-setup')) return;
    if (node.matches('.codebox')) {
      const code = node.querySelector('pre code, pre');
      if (code) out.push('```\n' + code.textContent.replace(/\n$/, '') + '\n```');
      return;
    }
    if (node.tagName === 'PRE') {
      out.push('```\n' + node.textContent.replace(/\n$/, '') + '\n```');
      return;
    }
    if (node.tagName === 'TABLE' || node.classList.contains('tablewrap')) {
      const table = node.tagName === 'TABLE' ? node : node.querySelector('table');
      if (table) out.push(tableMarkdown(table));
      return;
    }
    if (/^H[1-3]$/.test(node.tagName)) {
      const label = (node.childNodes[0] && node.childNodes[0].textContent || node.textContent).replace(/#$/, '').trim();
      out.push('#'.repeat(Number(node.tagName[1])) + ' ' + label);
      return;
    }
    if (node.tagName === 'LI') {
      out.push('- ' + children(node).trim());
      return;
    }
    if (node.matches('ul, ol')) {
      Array.from(node.children).forEach((child) => blockMarkdown(child, out));
      return;
    }
    if (node.matches('p, blockquote, figcaption')) {
      const text = children(node).trim();
      if (text) out.push(text);
      return;
    }
    Array.from(node.childNodes).forEach((child) => blockMarkdown(child, out));
  }

  function versionHeader() {
    const version = document.querySelector('.brand-version')?.textContent?.trim() || 'v0.1.4';
    return 'Volts developer guide · ' + version + '\n' + BASE;
  }

  function currentMarkdown() {
    const page = document.querySelector('.page:not([hidden])');
    const key = page?.dataset.key || 'home';
    const hash = location.hash || ('#' + key);
    const out = [versionHeader(), '', 'Source: ' + BASE + hash, ''];
    if (key === 'examples') {
      const recipe = page.querySelector('.recipe.is-current') || page.querySelector('.recipe');
      const setup = page.querySelector('.example-setup');
      if (setup) blockMarkdown(setup, out);
      if (recipe) blockMarkdown(recipe, out);
      return out.join('\n\n').replace(/\n{3,}/g, '\n\n').trim() + '\n';
    }
    if (key === 'api') {
      const id = (location.hash.split('/')[1] || '');
      const article = id && document.getElementById(id);
      if (article && article.matches('[data-api-id]')) {
        out.push('# ' + (article.querySelector('.api-name')?.textContent || id));
        blockMarkdown(article, out);
        return out.join('\n\n').replace(/\n{3,}/g, '\n\n').trim() + '\n';
      }
    }
    const title = page.querySelector('h1');
    if (title) out.push('# ' + title.textContent.trim());
    const prose = page.querySelector('.prose') || page;
    Array.from(prose.childNodes).forEach((child) => {
      if (child === title) return;
      blockMarkdown(child, out);
    });
    return out.join('\n\n').replace(/\n{3,}/g, '\n\n').trim() + '\n';
  }

  function updateScope() {
    const page = document.querySelector('.page:not([hidden])');
    const key = page?.dataset.key || 'home';
    if (key === 'examples') {
      const recipe = page.querySelector('.recipe.is-current h2');
      pageScope.textContent = 'Copies the current example' + (recipe ? ' (' + recipe.textContent.replace(/#$/, '').trim() + ')' : '') + ' with its setup notes.';
    } else if (key === 'api' && location.hash.includes('/')) {
      pageScope.textContent = 'Copies the selected API entry when a member hash is open; otherwise the API chapter.';
    } else {
      const title = page?.querySelector('h1')?.textContent?.trim() || 'this chapter';
      pageScope.textContent = 'Copies ' + title + ' as Markdown, with a version header and absolute links.';
    }
  }

  function open(from) {
    opener = from || document.activeElement;
    updateScope();
    if (!dialog.open) dialog.showModal();
    const first = $('#ai-copy-page');
    if (first) first.focus({ preventScroll: true });
  }

  function close() {
    if (dialog.open) dialog.close();
  }

  dialog.addEventListener('close', () => {
    if (opener && opener.focus) opener.focus({ preventScroll: true });
  });

  dialog.addEventListener('click', (e) => {
    if (e.target !== dialog) return;
    const r = dialog.getBoundingClientRect();
    const inside = e.clientX >= r.left && e.clientX <= r.right && e.clientY >= r.top && e.clientY <= r.bottom;
    if (!inside) close();
  });

  document.addEventListener('click', (e) => {
    const t = e.target.closest('[data-ai-open]');
    if (!t) return;
    e.preventDefault();
    open(t);
  });

  $('#ai-close').addEventListener('click', close);

  $('#ai-copy-page').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    const ok = await copyText(currentMarkdown());
    flash(btn, ok ? 'Copied!' : 'Copy failed');
    say(ok ? 'Current page copied as Markdown.' : 'Copy failed. Select the page text and copy it manually.');
  });

  $('#ai-copy-prompt').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    const ok = await copyText(PROMPT);
    flash(btn, ok ? 'Copied!' : 'Copy failed');
    say(ok ? 'Prompt copied. Paste it into your AI assistant.' : 'Copy failed. Select the prompt text and copy it manually.');
  });

  $('#ai-copy-full').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    btn.disabled = true;
    try {
      const t = await loadGuide();
      const ok = await copyText(t);
      flash(btn, ok ? 'Copied!' : 'Copy failed');
      say(ok ? 'Full guide copied as Markdown.' : 'Copy failed. Open llms-full.txt and copy it from there.');
    } catch (_) {
      flash(btn, 'Load failed');
      say('Could not load the full guide. Open llms-full.txt directly.');
    } finally {
      btn.disabled = false;
    }
  });

  $('#ai-copy-url').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    const ok = await copyText(FULL);
    flash(btn, ok ? 'Copied!' : 'Copy failed');
    say(ok ? 'Link copied: ' + FULL : 'Copy failed. The link is shown above.');
  });
})();
