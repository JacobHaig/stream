// SQL assistance for the step panel. The planner supplies the columns,
// function signatures and types. Only the edit range is decided here.
import { h } from '../util.js';
import { functions } from './model.js';

// Keep unusual names and SQL keywords usable as column references.
const reserved = new Set(('all and as between by case cast create cross distinct else end except false from full ' +
  'group having ilike in inner intersect is join left like limit natural not null on or order outer right rlike ' +
  'select then true union using when where with').split(' '));

function identifier(name) {
  if (/^[A-Za-z_]\w*$/.test(name) && !reserved.has(name.toLowerCase())) return name;
  return '`' + name.replaceAll('`', '``') + '`';
}

export function columnName(column, alias) {
  return (column.alias && !alias ? column.alias + '.' : '') + identifier(column.name);
}

// Ignore quoted text, line comments and nested block comments. A caret
// before a closing quote is still inside the literal.
function inCode(before) {
  let quote = '';
  let raw = false;
  let depth = 0;
  for (let index = 0; index < before.length; index++) {
    const char = before[index], next = before[index + 1];
    if (quote) {
      if (char === '\\' && !raw) index++;
      else if (char === quote && next === quote) index++;
      else if (char === quote) quote = '';
    } else if (char === '/' && next === '*') {
      depth++;
      index++;
    } else if (depth) {
      if (char === '*' && next === '/') { depth--; index++; }
    } else if (char === '-' && next === '-') {
      index = before.indexOf('\n', index);
      if (index < 0) return false;
    } else if (char === "'" || char === '"' || char === '`') {
      quote = char;
      raw = char === '`' || /\br$/i.test(before.slice(0, index));
    }
  }
  return !quote && !depth;
}

function target(input, mode) {
  const start = input.selectionStart;
  const end = input.selectionEnd;
  const before = input.value.slice(0, start);
  if (!inCode(before)) return null;
  const selected = start !== end;
  if (mode === 'auto' && selected) return null;
  const word = selected ? '' : before.match(/(?<![\p{L}\p{N}_])[\p{L}_][\p{L}\p{N}_]*$/u)?.[0] || '';
  const prefix = before.slice(0, start - word.length);
  const alias = prefix.match(/\b(\w+)\.\s*$/)?.[1].toLowerCase();
  if (mode === 'auto' && ((!word && !alias && !/[(,]\s*$/.test(before)) || /\bas\s+$/i.test(prefix))) return null;
  // Replace the suffix too when completing in the middle of a word.
  const suffix = selected ? '' : input.value.slice(end).match(/^[\p{L}\p{N}_]*/u)[0];
  return { from: start - word.length, to: end + suffix.length, word: word.toLowerCase(), alias };
}

export function functionsFor(spec) {
  return ['column', 'columns'].includes(spec.type) ? [] :
    functions().filter(entry => spec.type === 'aggregates' || entry.class !== 'aggregate');
}

export function attachCompletion(row, input, spec, columns, { expanded = false } = {}) {
  const list = h('div', { class: 'typeahead-list', id: input.id + '-options',
    role: 'listbox', 'aria-label': 'SQL suggestions', hidden: true });
  const hint = h('span', { id: input.id + '-hint' }, 'Ctrl+Space');
  const tools = h('div', { class: 'ed-insert' });
  const search = h('input', { type: 'search', class: 'input', hidden: true,
    autocomplete: 'off', 'aria-controls': list.id, 'aria-autocomplete': 'list' });
  let selection;
  let mode;
  let waiting = false;
  let inserting = false;
  let active;
  let items;
  const available = functionsFor(spec);

  function button(label, group) {
    return h('button', { type: 'button', class: 'btn sm', 'aria-controls': list.id,
      'aria-label': 'Insert ' + label.toLowerCase(), onclick: () => {
        if (mode === group) { close(); input.focus(); return; }
        search.value = '';
        search.placeholder = 'Find ' + label.toLowerCase();
        search.setAttribute('aria-label', search.placeholder);
        show(group);
        if (!search.hidden) search.focus();
      } }, label);
  }
  if (!expanded) {
    tools.append(button('Columns', 'columns'));
    if (available.length) tools.append(button('Functions', 'functions'));
  }
  tools.append(hint);
  row.querySelector('.expr').after(tools, search, list);
  input.setAttribute('aria-controls', list.id);
  input.setAttribute('aria-autocomplete', 'list');
  input.setAttribute('aria-keyshortcuts', 'Control+Space');

  function candidates(range, group) {
    const matches = [];
    const browsing = group === 'functions' || group === 'columns';
    const prefix = browsing ? search.value.trim().toLowerCase() : range.word;
    if (group !== 'functions') {
      for (const column of columns) {
        if (range.alias && range.alias !== column.alias) continue;
        const name = spec.type === 'column' ? column.name : columnName(column, range.alias);
        const matchesName = browsing ? name.toLowerCase().includes(prefix) :
          column.name.toLowerCase().startsWith(prefix) || name.toLowerCase().startsWith(prefix);
        if (matchesName) {
          matches.push({ value: name, detail: column.type });
        }
      }
    }
    if (group !== 'columns' && !range.alias) {
      for (const entry of available) {
        if (browsing ? entry.name.toLowerCase().includes(prefix) : entry.name.toLowerCase().startsWith(prefix)) {
          matches.push({ value: entry.name + '(', label: entry.signature, detail: entry.returns, doc: entry.doc });
        }
      }
    }
    // Keep automatic suggestions short. The searchable lists include
    // every match, even on a source with many columns.
    return group === 'auto' ? matches.slice(0, 12) : matches;
  }

  function close() {
    mode = null;
    waiting = false;
    list.hidden = search.hidden = true;
    search.removeAttribute('aria-activedescendant');
    input.removeAttribute('aria-activedescendant');
    list.replaceChildren();
  }

  function move(index) {
    const old = list.children[active];
    old?.classList.remove('on');
    old?.setAttribute('aria-selected', 'false');
    active = index;
    const option = list.children[index];
    option.classList.add('on');
    option.setAttribute('aria-selected', 'true');
    (search.hidden ? input : search).setAttribute('aria-activedescendant', option.id);
    option.scrollIntoView({ block: 'nearest' });
  }

  function show(group) {
    const range = target(input, group);
    if (!range) return close();
    items = candidates(range, group);
    if (group === 'auto' && !items.length) {
      close();
      waiting = !columns.length;
      return;
    }
    // A completed name should leave Enter and Tab to the textarea.
    if (group === 'auto' && items.some(item => item.value.toLowerCase() === range.word)) return close();
    waiting = false;
    selection = [input.selectionStart, input.selectionEnd];
    mode = group;
    search.hidden = group !== 'columns' && group !== 'functions';
    input.removeAttribute('aria-activedescendant');
    search.removeAttribute('aria-activedescendant');
    list.replaceChildren(...items.map((item, index) => h('div', {
      class: 'typeahead-item', id: list.id + '-' + index, role: 'option',
      'data-value': item.value, title: item.doc, 'aria-selected': 'false',
      onmousedown: event => event.preventDefault(), onclick: () => pick(index),
    }, h('b', null, item.label || item.value), h('i', null, item.detail),
      item.doc ? h('small', null, item.doc) : null)));
    list.hidden = false;
    if (items.length) move(0);
    else {
      input.removeAttribute('aria-activedescendant');
      list.append(h('div', { class: 'ed-over', role: 'status' },
        range.alias ? 'No matching columns for this input.' : 'No suggestions here. Check the input or try another name.'));
    }
  }

  function pick(index) {
    const range = target(input, mode);
    if (selection[0] !== input.selectionStart || selection[1] !== input.selectionEnd) return close();
    const item = items[index];
    if (!range || !item) return close();
    apply(item.value, range);
  }

  function apply(value, range) {
    if (spec.type === 'column') range = { from: 0, to: input.value.length };
    const call = spec.type !== 'column' && value.endsWith('(');
    if (call && input.value[range.to] === '(') range.to++;
    close();
    input.setRangeText(value, range.from, range.to, 'end');
    input.focus();
    // Notify the same undo and validation path as typing. Only a function
    // call opens another suggestion list, for its first argument.
    inserting = !call;
    input.dispatchEvent(new Event('input', { bubbles: true }));
    inserting = false;
  }

  input.addEventListener('input', event => {
    if (event.isComposing || inserting) close(); else show('auto');
  });
  search.addEventListener('input', () => show(mode));
  row.addEventListener('keydown', event => {
    if (event.target !== search && event.target !== input) return;
    if (event.isComposing) return;
    if (event.target === input && event.key === ' ' && event.ctrlKey) {
      event.preventDefault();
      show('all');
    } else if (mode && event.key === 'Escape') {
      event.stopPropagation();
      event.preventDefault();
      close();
      input.focus();
    } else if (mode && items.length && ['ArrowDown', 'ArrowUp'].includes(event.key)) {
      event.preventDefault();
      move((active + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length);
    } else if (mode && items.length && !event.shiftKey && !event.ctrlKey && !event.metaKey && ['Enter', 'Tab'].includes(event.key)) {
      event.preventDefault();
      pick(active);
    } else if (event.key === 'Tab') close();
  });
  input.addEventListener('selectionchange', () => {
    if (mode && document.activeElement === input &&
        (input.selectionStart !== selection[0] || input.selectionEnd !== selection[1])) show(mode);
  });
  row.addEventListener('focusout', event => { if (!row.contains(event.relatedTarget)) close(); });
  return {
    close,
    insertFunction(entry) {
      const range = target(input, 'functions');
      if (!range || range.alias) return false;
      apply(entry.name + '(', range);
      return true;
    },
    update(next) {
      const changed = next.length !== columns.length || next.some((column, index) =>
        column.name !== columns[index].name || column.type !== columns[index].type || column.alias !== columns[index].alias);
      columns = next;
      if (mode && changed) show(mode);
      else if (waiting && changed && document.activeElement === input) show('auto');
      return changed;
    },
    insert(column) {
      if (spec.type === 'column') {
        apply(column.name);
        return true;
      }
      const range = target(input, 'columns');
      if (!range) return false;
      const atEnd = input.selectionStart === input.value.length;
      const append = value => apply(value, { from: input.value.length, to: input.value.length });
      if (atEnd && column.alias === 'right_rows' && columns.some(left =>
        left.alias === 'left_rows' && input.value.trimEnd().endsWith(columnName(left)) &&
          /(?:^|\band)\s*$/i.test(input.value.trimEnd().slice(0, -columnName(left).length)))) {
        append(' = ' + columnName(column));
      } else if (range.alias && column.alias !== range.alias) {
        return false;
      } else if (atEnd && ['columns', 'projections'].includes(spec.type) && /[\w`)]$/.test(input.value)) {
        append(', ' + columnName(column));
      } else apply(columnName(column, range.alias), range);
      return true;
    },
  };
}
