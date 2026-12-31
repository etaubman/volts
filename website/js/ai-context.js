// The dialog copies text for the visitor to share. Fetch the export relative
// to this deployment so local previews use the matching guide. The prompt
// and share link use the public URL so they work outside the preview.
(() => {
  'use strict';
  const BASE = 'https://volts.ethantaubman.com/';
  const FULL = BASE + 'llms-full.txt';
  const INDEX = BASE + 'llms.txt';
  const PROMPT = 'Read the Volts developer guide at ' + FULL + ' (a Markdown export of ' + BASE + '). ' +
    'Use it as the reference for Volts commands, message formats, configuration, durability and operations. ' +
    'Ask what I need to run or integrate, then give steps, commands and examples from the guide. Mark opt-in or unqualified features as such.';

  const dialog = document.getElementById('ai-dialog');
  if (!dialog) return;
  const $ = (s) => dialog.querySelector(s);
  const promptBox = $('#ai-prompt');
  const sizeNote = $('#ai-size');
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

  // Opening the dialog starts the download. A click during that download
  // shares its promise. Clear a failed attempt so the next click can retry.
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
    // The character count gives a rough context estimate. Actual token
    // counts vary with the model and with the amount of code in the guide.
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

  function open(from) {
    opener = from || document.activeElement;
    if (!dialog.open) dialog.showModal();
    loadGuide().catch(() => { sizeNote.textContent = 'Full guide: Markdown export at ' + FULL; });
    const first = $('#ai-copy-prompt');
    if (first) first.focus({ preventScroll: true });
  }

  function close() {
    if (dialog.open) dialog.close();
  }

  dialog.addEventListener('close', () => {
    if (opener && opener.focus) opener.focus({ preventScroll: true });
  });

  // Clicks on empty dialog padding and the backdrop both target the dialog.
  // Use its bounds to distinguish them.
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
      // A slow download can outlast browser permission for this gesture.
      // Report success only after one of the clipboard methods succeeds.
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
