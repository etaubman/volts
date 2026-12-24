(() => {
  'use strict';
  const KEYWORDS = {
    rust: 'as async await break const continue crate dyn else enum extern false fn for if impl in let loop match mod move mut pub ref return self Self static struct super trait true type unsafe use where while',
    python: 'False None True and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield',
    c: 'auto break case char const continue default do double else enum extern float for goto if inline int long register restrict return short signed sizeof static struct switch typedef union unsigned void volatile while _Bool',
    cpp: 'alignas alignof auto bool break case catch char class const constexpr continue default delete do double else enum explicit export extern false float for friend goto if inline int long mutable namespace new noexcept nullptr operator private protected public register return short signed sizeof static struct switch template this throw true try typedef typeid typename union unsigned using virtual void volatile while',
    java: 'abstract assert boolean break byte case catch char class const continue default do double else enum extends final finally float for goto if implements import instanceof int interface long native new package private protected public return short static strictfp super switch synchronized this throw throws transient try void volatile while true false null var',
    csharp: 'abstract as base bool break byte case catch char checked class const continue decimal default delegate do double else enum event explicit extern false finally fixed float for foreach goto if implicit in int interface internal is lock long namespace new null object operator out override params private protected public readonly ref return sbyte sealed short sizeof stackalloc static string struct switch this throw true try typeof uint ulong unchecked unsafe ushort using virtual void volatile while async await var',
    javascript: 'async await break case catch class const continue debugger default delete do else export extends false finally for from function if import in instanceof let new null of return static super switch this throw true try typeof var void while with yield',
    typescript: 'abstract any as async await boolean break case catch class const constructor continue debugger declare default delete do else enum export extends false finally for from function if implements import in infer instanceof interface keyof let namespace never new null number object of private protected public readonly return static string super switch this throw true try type typeof undefined unknown var void while with yield',
    sh: 'case do done elif else esac fi for function if in then until while export local return exit',
    sql: 'SELECT FROM WHERE AND OR NOT LIMIT INSERT UPDATE DELETE JOIN ON AS IN IS NULL ORDER BY GROUP'
  };
  const ALIAS = { mts: 'typescript', ts: 'typescript', mjs: 'javascript', js: 'javascript', py: 'python', rs: 'rust', cs: 'csharp', h: 'c', hpp: 'cpp' };
  const COLLAPSE_AFTER = 28;

  const escape = (s) => s.replace(/[&<>]/g, (a) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[a]));
  const words = (lang) => new Set((KEYWORDS[lang] || '').split(/\s+/).filter(Boolean));

  function languageOf(box) {
    const label = box.querySelector(':scope > div span')?.textContent.trim() || '';
    const recipe = box.closest('.recipe');
    if (/^examples\/run\b/.test(box.querySelector('code')?.textContent || '') || label === 'Shell' || label.startsWith('Run from')) return 'sh';
    const ext = label.match(/\.([A-Za-z0-9]+)$/)?.[1]?.toLowerCase();
    if (ext) return ALIAS[ext] || ext;
    if (label === 'SQL') return 'sql';
    if (recipe) return recipe.dataset.language;
    const named = label.toLowerCase().replace('c++', 'cpp').replace('c#', 'csharp');
    return KEYWORDS[named] ? named : '';
  }

  function highlightLine(line, lang, state) {
    const keys = words(lang);
    let i = 0, out = '';
    const push = (cls, text) => { out += cls ? `<span class="${cls}">${escape(text)}</span>` : escape(text); };
    if (state.block) {
      const end = line.indexOf('*/');
      if (end < 0) { push('cm', line); return out; }
      push('cm', line.slice(0, end + 2));
      state.block = false;
      return out + highlightLine(line.slice(end + 2), lang, state);
    }
    if (state.triple) {
      const end = line.indexOf(state.triple);
      if (end < 0) { push('s', line); return out; }
      push('s', line.slice(0, end + state.triple.length));
      const quote = state.triple;
      state.triple = '';
      return out + highlightLine(line.slice(end + quote.length), lang, state);
    }
    while (i < line.length) {
      const rest = line.slice(i);
      if ((lang === 'python' || lang === 'sh') && rest[0] === '#') { push('c1', rest); break; }
      if (lang !== 'python' && lang !== 'sh' && rest.startsWith('//')) { push('c1', rest); break; }
      if (lang !== 'python' && lang !== 'sh' && rest.startsWith('/*')) {
        const end = rest.indexOf('*/', 2);
        if (end < 0) { push('cm', rest); state.block = true; break; }
        push('cm', rest.slice(0, end + 2));
        i += end + 2;
        continue;
      }
      if (lang === 'python' && (rest.startsWith('"""') || rest.startsWith("'''"))) {
        const q = rest.slice(0, 3);
        const end = rest.indexOf(q, 3);
        if (end < 0) { push('s', rest); state.triple = q; break; }
        push('s', rest.slice(0, end + 3));
        i += end + 3;
        continue;
      }
      if (rest[0] === '"' || rest[0] === "'" || (rest[0] === '`' && (lang === 'javascript' || lang === 'typescript'))) {
        const q = rest[0];
        let j = 1;
        while (j < rest.length) {
          if (rest[j] === '\\') { j += 2; continue; }
          if (rest[j] === q) { j++; break; }
          j++;
        }
        push(q === "'" ? 's1' : 's2', rest.slice(0, j));
        i += j;
        continue;
      }
      const num = rest.match(/^(?:0x[\da-fA-F_]+|\d[\d_]*\.?[\d_]*(?:[eE][+-]?\d+)?)/);
      if (num && (i === 0 || !/\w/.test(line[i - 1]))) { push('mi', num[0]); i += num[0].length; continue; }
      const id = rest.match(/^[A-Za-z_][\w]*/);
      if (id) {
        const word = id[0];
        const next = rest.slice(word.length).match(/^\s*\(/);
        push(keys.has(word) ? 'k' : next ? 'nf' : 'n', word);
        i += word.length;
        continue;
      }
      if (/\s/.test(rest[0])) {
        const ws = rest.match(/^\s*/)[0];
        push('w', ws);
        i += ws.length;
        continue;
      }
      push('o', rest[0]);
      i++;
    }
    return out;
  }

  function enhance(box) {
    const code = box.querySelector('pre code');
    if (!code || code.dataset.ready) return;
    if (code.querySelector('span')) {
      code.dataset.ready = '1';
      return;
    }
    const source = code.textContent;
    const lang = languageOf(box);
    const lines = source.split('\n');
    const numbered = (box.querySelector(':scope > div span')?.textContent || '').startsWith('examples/');
    if (lang) {
      const state = {};
      code.innerHTML = lines.map((line, index) => {
        const body = highlightLine(line, lang, state);
        const nl = index < lines.length - 1 ? '\n' : '';
        return numbered ? `<span class="line" data-ln="${index + 1}">${body}${nl}</span>` : body + nl;
      }).join('');
    } else if (numbered) {
      code.innerHTML = lines.map((line, index) =>
        `<span class="line" data-ln="${index + 1}">${escape(line)}${index < lines.length - 1 ? '\n' : ''}</span>`
      ).join('');
    }
    if (numbered) box.classList.add('has-lines');
    if (lines.length > COLLAPSE_AFTER) {
      box.classList.add('is-collapsible', 'is-collapsed');
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'expand';
      button.setAttribute('aria-expanded', 'false');
      button.textContent = `Show all ${lines.length} lines`;
      box.querySelector(':scope > div .codebox-actions, :scope > div')?.append(button);
      button.addEventListener('click', () => {
        const collapsed = box.classList.toggle('is-collapsed');
        button.setAttribute('aria-expanded', collapsed ? 'false' : 'true');
        button.textContent = collapsed ? `Show all ${lines.length} lines` : 'Show fewer lines';
      });
    }
    code.dataset.ready = '1';
  }

  document.querySelectorAll('.codebox').forEach(enhance);
})();
