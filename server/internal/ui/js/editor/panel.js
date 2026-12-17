// The configuration panel. Every control is built from the Go registry,
// so there is no per-kind JavaScript here: a new node kind is a Go change
// and a reload.
//
// An expression field is the one control that is more than a text box. It
// offers the columns that actually reach the step, with their types, and
// the planner's own function list; it says what the expression works out
// to; and it underlines the exact characters an error is about.

import { h, clear } from '../util.js';
import * as api from '../api.js';
import { field as fieldRowOf, exprInput, emptyState, typeTag, typeahead } from '../components.js';
import { kindOf, functions, editable, projectRoot } from './model.js';

export function createPanel(host, handlers) {
  let node = null;
  let result = null;
  let problems = [];
  let fields;
  // browsing is the folder browser that is open, if one is: which step and
  // field it fills, and the folder it shows. It lives here and not in the
  // browser's own elements because the panel is redrawn on every answer
  // from the planner, and a redraw must not shut it.
  let browsing = null;

  host.addEventListener('keydown', event => {
    if (event.key === 'Escape') { event.preventDefault(); handlers.onEscape(); }
  });

  function draw() {
    const typing = whereTheCaretIs();
    // Removing a focused field can fire change synchronously. After Undo
    // that would write the discarded value back into the same step.
    fields?.abort();
    fields = new AbortController();
    clear(host);
    if (!node) {
      host.append(emptyState('Step settings',
        'Select a step to edit its fields and preview its rows.'));
      return;
    }
    const kind = kindOf(node.kind);
    const found = result && result.nodes[node.id];
    host.append(h('div', { class: 'ed-panel-head' },
      h('h2', null, kind.label),
      h('p', null, kind.help)));

    host.append(columnsIn(found));

    const form = h('div', { class: 'ed-form' });
    for (const spec of kind.fields) form.append(fieldRow(spec, found));
    host.append(form);

    const general = problems.filter(problem => problem.node === node.id && !kind.fields.some(field => field.name === problem.field));
    for (const problem of general) {
      host.append(h('p', { class: 'ed-problem ed-' + problem.severity }, problem.message));
    }
    if (found?.state === 'waiting' && !problems.some(problem => problem.node === node.id)) {
      host.append(h('p', { class: 'ed-problem ed-info' }, 'Waiting for input rows to determine the columns.'));
    }
    if (found && found.state === 'blocked') {
      host.append(h('p', { class: 'ed-problem ed-info' },
        'Not checked yet: an earlier step has a problem. Fix that one and this one is checked again.'));
    }

    host.append(h('div', { class: 'ed-panel-actions' },
      h('button', { class: 'btn', id: 'ed-preview-btn', onclick: () => handlers.onPreview(node.id) }, 'Show rows'),
      h('button', { class: 'btn danger', id: 'ed-delete-btn', onclick: () => handlers.onDelete(node.id) }, 'Delete step')));

    if (found && found.columns && found.columns.length) {
      host.append(h('details', { class: 'ed-columns-out' },
        h('summary', null, `Columns out (${found.columns.length})`),
        columnList(found.columns)));
    }
    putTheCaretBack(typing);
  }

  // The panel is rebuilt every time the planner answers, which is while
  // the person is still typing. Without these two, each answer would
  // take the caret out of the field and shut the completion list, so the
  // field would fight the person who is using it.
  function whereTheCaretIs() {
    const active = host.ownerDocument.activeElement;
    // Only a box being typed in has a caret to keep: a button inside a
    // field (Browse, a folder, Use this folder) has a value of nothing,
    // which would be written back over the field.
    if (!active || !host.contains(active) || !active.matches('input, select, textarea')) return null;
    const owner = active.closest('[data-field]');
    if (!owner) return null;
    return {
      field: owner.getAttribute('data-field'),
      start: active.selectionStart,
      end: active.selectionEnd,
      owner: active.dataset.owner,
    };
  }

  function putTheCaretBack(typing) {
    if (typing?.owner !== node.id) return;
    const input = host.querySelector(
      '[data-owner][data-field="' + typing.field + '"]');
    if (!input) return;
    // The caret goes back before the focus, not after: focusing reopens
    // the completion list, and the list offers what is in front of the
    // caret. Focus first and it would read a caret at position zero and
    // offer nothing.
    if (input.setSelectionRange && typing.start !== null && typing.start !== undefined) {
      input.setSelectionRange(typing.start, typing.end);
    }
    input.focus();
  }

  function columnsIn(found) {
    const columns = (found && found.input_columns) || [];
    const kind = kindOf(node.kind);
    if (!kind.inputs.length) {
      return h('div', { class: 'ed-columns-in' },
        h('p', { class: 'ed-over' }, 'This source has no incoming columns.'));
    }
    const wiredTo = handlers.wiredTo(node.id);
    return h('div', { class: 'ed-columns-in ed-inputs' },
      h('div', { class: 'ed-columns-label' }, 'Inputs'),
      kind.inputs.map((port) => {
        const feeder = wiredTo[port.name];
        return h('div', { class: 'ed-input' + (feeder ? '' : ' ed-input-open'), 'data-port': port.name },
          h('button', { class: 'btn sm', type: 'button', onclick: () => handlers.onConnect(port),
            'aria-label': 'Connect ' + port.label }, port.label + (feeder ? ' · Change' : ' · Connect')),
          feeder
            ? h('span', null, feeder)
            : h('span', { class: 'ed-input-hint' }, port.hint || 'Nothing is connected here yet.'));
      }),
      columns.length ? h('div', { class: 'ed-columns-label' }, `Columns in (${columns.length})`) : null,
      columns.length ? columnList(columns) : null);
  }

  function columnList(columns) {
    return h('div', { class: 'ed-chips' },
      columns.map((column) => h('span', { class: 'chip', title: column.name + ' is ' + column.type },
        h('b', null, column.name), typeTag(column.type))));
  }

  // fieldRow builds one control from the registry's description of it.
  // Everything visual comes from the design system: field() for a plain
  // control, exprInput() for a monospace expression with a sigil and a
  // note that says what it works out to, or what is wrong with it.
  function fieldRow(spec, found) {
    const problem = problems.find((entry) => entry.node === node.id && entry.field === spec.name);
    const resultType = found && found.field_types && found.field_types[spec.name];
    const note = resultType ? '\u2192 ' + resultType : (spec.help || '');
    const label = spec.label + (spec.required ? ' *' : '');

    const picker = {
      manual_csv: 'Edit data', catalog_table: 'Choose table', kafka_connection: 'Choose profile',
    };
    const choose = node.kind === 'read_delta' && spec.name === 'location' ? 'Change folder' : picker[spec.type];
    let row;
    let input;
    if (isCode(spec)) {
      const built = exprInput({
        label, multiline: true, sigil: sigil(spec), value: node.fields[spec.name] || '',
        placeholder: spec.placeholder || '', help: note,
        error: problem ? problem.message : null,
      });
      row = built.el;
      input = built.input;
    } else if (spec.type === 'catalog_table') {
      const path = node.fields[spec.name] || '';
      input = h('output', { tabindex: '0', title: path }, handlers.tableLabel(node));
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
      if (path) row.append(h('details', null, h('summary', null, 'Full path'), h('code', null, path)));
      row.append(h('button', { class: 'btn', onclick: () => handlers.onSource(node) }, choose));
    } else if (choose) {
      const manual = spec.type === 'manual_csv';
      input = h(manual ? 'textarea' : 'input', { class: 'input', readonly: true, rows: manual ? 4 : null });
      input.value = node.fields[spec.name] || '';
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
      row.append(h('button', { class: 'btn', onclick: () => handlers.onSource(node) }, choose));
    } else if (spec.type === 'choice') {
      input = h('select', { class: 'select' },
        spec.choices.map((choice) => h('option', { value: choice }, choice)));
      input.value = node.fields[spec.name] || spec.default || spec.choices[0];
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
    } else {
      input = h('input', {
        class: 'input', type: 'text', inputmode: spec.type === 'number' ? 'numeric' : null,
        placeholder: spec.placeholder || '', autocomplete: 'off', spellcheck: 'false',
        'aria-invalid': problem ? 'true' : null,
      });
      input.value = node.fields[spec.name] || '';
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
      if (spec.type === 'folder' && editable()) addFolderBrowser(row, input, spec);
    }
    // The caret is put back after a redraw by looking the field up by
    // name, and the walkthrough drives the panel the same way.
    row.setAttribute('data-field', spec.name);
    input.setAttribute('data-field', spec.name);
    input.dataset.owner = node.id;
    input.id = 'ed-field-' + spec.name;
    row.querySelector('label').htmlFor = input.id;
    input.required = spec.required;
    if (problem) {
      const message = row.querySelector('.error, .expr-note');
      message.id = input.id + '-error';
      input.setAttribute('aria-describedby', message.id);
      input.setAttribute('aria-invalid', String(problem.severity === 'error'));
    }

    // Dropping a step selects it before the previous input loses focus.
    // Send even the final change to the input's owner. The canvas ignores
    // events for steps that have since been removed.
    if (spec.type !== 'catalog_table') {
      const update = () => handlers.onField(input.dataset.owner, spec.name, input.value);
      input.addEventListener('input', update, { signal: fields.signal });
      input.addEventListener('change', update, { signal: fields.signal });
    }
    // Escape first shuts an open suggestion list, and only from a field
    // with nothing open goes back to the canvas. This listener is added
    // before the list's own, so it sees the list as it was.
    let completion = null;
    input.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && completion?.isOpen()) event.stopPropagation();
    });

    if (isCode(spec)) completion = attachCompletion(row, input, spec, found);
    if (problem) {
      const detail = problemBox(problem, input, spec);
      if (detail) row.append(detail);
    }
    return row;
  }

  // ---- the folder browser --------------------------------------------

  // addFolderBrowser puts a Browse button beside a folder field. It opens
  // the project's folders under the field, each with the number of files
  // a source can read in it, so the folder is picked, not typed.
  function addFolderBrowser(row, input, spec) {
    const browse = h('button', { class: 'btn', type: 'button', id: 'ed-browse-btn',
      'aria-expanded': String(isBrowsing(spec)),
      onclick: () => {
        if (isBrowsing(spec)) { browsing = null; draw(); return; }
        openFolder(spec, startingFolder(input.value));
      } }, 'Browse\u2026');
    const pick = h('div', { class: 'ed-folder-pick' });
    input.replaceWith(pick);
    pick.append(input, browse);
    if (isBrowsing(spec)) pick.after(folderList(input, spec));
  }

  function isBrowsing(spec) {
    return !!browsing && browsing.node === node.id && browsing.field === spec.name;
  }

  // startingFolder opens the browser where the field already points, when
  // that is inside the project, and at the project's top otherwise.
  function startingFolder(value) {
    const root = (projectRoot() || '').replaceAll('\\', '/').replace(/\/$/, '');
    const typed = (value || '').trim().replaceAll('\\', '/').replace(/\/$/, '');
    if (root && typed.toLowerCase().startsWith(root.toLowerCase() + '/')) return typed.slice(root.length + 1);
    return '';
  }

  async function openFolder(spec, inside) {
    browsing = { node: node.id, field: spec.name, path: inside, listing: null, error: '' };
    draw();
    const asked = browsing;
    try {
      asked.listing = await api.get('/api/editor/folders?path=' + encodeURIComponent(inside));
    } catch (error) {
      // A folder that has gone (or was typed wrong) opens the top instead.
      if (asked !== browsing) return;
      if (inside) return openFolder(spec, '');
      asked.error = error.message;
    }
    if (browsing === asked) draw();
  }

  function folderList(input, spec) {
    const box = h('div', { class: 'ed-folders', id: 'ed-folders', role: 'group', 'aria-label': 'Folders in the project' });
    const listing = browsing.listing;
    if (browsing.error) { box.append(h('p', { class: 'ed-over' }, browsing.error)); return box; }
    if (!listing) { box.append(h('p', { class: 'ed-over' }, 'Reading the project\u2026')); return box; }

    // The path so far, each part a way back up.
    const crumbs = h('div', { class: 'ed-folder-crumbs' },
      h('button', { type: 'button', 'data-path': '', onclick: () => openFolder(spec, '') }, 'project'));
    let walked = '';
    for (const part of listing.path ? listing.path.split('/') : []) {
      walked = walked ? walked + '/' + part : part;
      const target = walked;
      crumbs.append(h('span', null, '/'),
        h('button', { type: 'button', 'data-path': target, onclick: () => openFolder(spec, target) }, part));
    }
    box.append(crumbs);

    const list = h('div', { class: 'ed-folder-list' });
    if (!listing.top) {
      list.append(h('button', { type: 'button', class: 'ed-folder-item', 'data-path': listing.parent,
        onclick: () => openFolder(spec, listing.parent) }, h('b', null, '\u2191 up'), h('i', null, '')));
    }
    for (const folder of listing.folders) {
      list.append(h('button', { type: 'button', class: 'ed-folder-item', 'data-path': folder.path,
        title: folder.full, onclick: () => openFolder(spec, folder.path) },
        h('b', null, folder.name),
        h('i', null, folder.data_files ? filesText(folder.data_files) : '')));
    }
    if (!listing.folders.length) list.append(h('p', { class: 'ed-over' }, 'No folders inside this one.'));
    box.append(list);

    box.append(h('div', { class: 'ed-folder-foot' },
      h('span', null, listing.data_files ? filesText(listing.data_files) + ' here' : 'No JSON or CSV files here'),
      h('button', { type: 'button', class: 'btn', onclick: () => { browsing = null; draw(); } }, 'Cancel'),
      h('button', { type: 'button', class: 'btn primary', id: 'ed-folder-use', disabled: listing.top || null,
        onclick: () => {
          browsing = null;
          input.value = listing.full;
          handlers.onField(input.dataset.owner, spec.name, listing.full);
          draw();
        } }, 'Use this folder')));
    return box;
  }

  function filesText(count) { return count + (count === 1 ? ' file' : ' files'); }

  // sigil marks what kind of text a field holds, so an expression box
  // never looks like a plain name box.
  function sigil(spec) {
    if (spec.type === 'expression') return 'fx';
    if (spec.type === 'aggregates') return '\u03a3';
    return 'col';
  }

  // problemBox points at the exact characters the complaint is about.
  // The complaint itself is already under the field, written there by
  // the design system's field and exprInput; an input cannot underline
  // part of itself, so the panel echoes the text in a monospace line and
  // marks the span there, with the planner's own fix beside it.
  function problemBox(problem, input, spec) {
    const text = node.fields[spec.name] || '';
    const marked = problem.span && problem.span.length === 2 &&
      problem.span[1] > problem.span[0] && problem.span[1] <= text.length;
    const context = problem.input_empty ? 'Waiting for input columns' :
      [problem.input, problem.column].filter(Boolean).join(' · ');
    if (!marked && !problem.suggestion && !context) return null;
    const box = h('div', { class: 'ed-problem ed-' + problem.severity, 'data-field': spec.name });
    if (context) box.append(h('div', null, context));
    if (marked) {
      box.append(h('div', { class: 'ed-span' },
        h('span', null, text.slice(0, problem.span[0])),
        h('u', null, text.slice(problem.span[0], problem.span[1])),
        h('span', null, text.slice(problem.span[1]))));
    }
    if (problem.suggestion && marked && problem.column) {
      box.append(h('button', { class: 'ed-fix', type: 'button', onclick: () => {
        if (input.value !== text) return;
        const span = problem.span;
        const fixed = text.slice(0, span[0]) + problem.suggestion + text.slice(span[1]);
        input.value = fixed;
        handlers.onField(input.dataset.owner, spec.name, fixed);
      } }, 'Use ' + problem.suggestion));
    }
    if (problem.suggestion && !(marked && problem.column)) box.append(h('div', null, problem.suggestion));
    return box;
  }

  // ---- completion ----------------------------------------------------

  // attachCompletion offers, for the word in front of the caret, the
  // columns that reach this step with their types and the planner's own
  // functions. The list itself is the design system's typeahead.
  function attachCompletion(row, input, spec, found) {
    const columns = (found && found.input_columns) || [];
    const wantAggregates = spec.type === 'aggregates';

    function candidates(prefix) {
      const lowered = prefix.toLowerCase();
      const out = [];
      for (const column of columns) {
        if (column.name.toLowerCase().startsWith(lowered)) {
          out.push({ value: column.name, detail: column.type, note: 'column' });
        }
      }
      if (spec.type === 'columns') return out.slice(0, 12);
      for (const fn of functions()) {
        if (!wantAggregates && fn.class === 'aggregate') continue;
        if (fn.name.startsWith(lowered)) {
          out.push({ value: fn.name + '(', label: fn.signature, detail: fn.returns, note: fn.class, doc: fn.doc, again: true });
        }
      }
      return out.slice(0, 12);
    }

    return typeahead(input, {
      host: row,
      suggest(text, caret) {
        const before = text.slice(0, caret);
        const match = before.match(/[A-Za-z_][A-Za-z0-9_]*$/);
        const word = match ? match[0] : '';
        // Right after an opening bracket or a comma an argument goes next,
        // so the list opens with nothing typed: picking sum( goes straight
        // on to the column to sum.
        if (!word && !/[(,]\s*$/.test(before)) return null;
        return { items: candidates(word), from: caret - word.length, to: caret };
      },
      onPick(text) { handlers.onField(input.dataset.owner, spec.name, text); },
    });
  }

  return {
    refreshTableLabel() {
      // Keep the full path open and preserve the picker's return focus.
      const display = host.querySelector('output#ed-field-location');
      if (display) display.value = handlers.tableLabel(node);
    },
    show(nextNode, nextResult) {
      // Validation can finish while the user is inspecting a table path.
      const keepPath = nextNode?.kind === 'read_table' && nextNode.id === node?.id &&
        host.querySelector('output#ed-field-location')?.title === nextNode.fields.location &&
        host.querySelector('.ed-form details[open]');
      if (nextNode?.id !== node?.id) {
        browsing = null;
        host.scrollTop = 0;
      }
      node = nextNode;
      result = nextResult;
      problems = (nextResult && nextResult.problems) || [];
      draw();
      if (keepPath) host.querySelector('.ed-form details').open = true;
    },
    focusFirstField() {
      const first = host.querySelector('.ed-form [data-owner]');
      if (first) { first.focus(); if (first.select) first.select(); }
    },
    node: () => node,
  };
}

function isCode(spec) {
  return spec.type === 'expression' || spec.type === 'columns' || spec.type === 'aggregates';
}
