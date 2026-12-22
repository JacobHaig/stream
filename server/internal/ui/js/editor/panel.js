// The configuration panel builds its controls from the Go registry.
//
// An expression field is the one control that is more than a text box. It
// offers the columns that actually reach the step, with their types, and
// the planner's own function list; it says what the expression works out
// to; and it underlines the exact characters an error is about.

import { h, clear } from '../util.js';
import * as api from '../api.js';
import { field as fieldRowOf, exprInput, emptyState, typeTag, icon } from '../components.js';
import { kindOf, editable, projectRoot, expectationRules, summary } from './model.js';
import { attachCompletion, columnName } from './completion.js';
import { expandField, inputColumns, sideName } from './expanded.js';

export function createPanel(host, handlers) {
  let node = null;
  let result = null;
  let problems = [];
  let fields;
  let columns = [];
  let expanded;
  const editors = new Map();
  // browsing is the folder browser that is open, if one is: which step and
  // field it fills, and the folder it shows. It lives here and not in the
  // browser's own elements because the panel is redrawn on every answer
  // from the planner, and a redraw must not shut it.
  let browsing = null;

  host.addEventListener('keydown', event => {
    if (!event.isComposing && event.key === 'Escape') { event.preventDefault(); handlers.onEscape(); }
  });

  function draw(refresh = false) {
    // A validation response must not remove a focused step shortcut.
    if (refresh && !node && host.contains(document.activeElement)) return;
    const typing = whereTheCaretIs();
    const kind = node && kindOf(node.kind);
    // Keep expression editors and fieldless steps' actions connected
    // during validation. Replacing them interrupts typing and loses focus.
    const keep = refresh && kind && (editors.size || !kind.fields.length);
    if (!keep) {
      // Removing a focused field can fire change synchronously. After Undo
      // that would write the discarded value back into the same step.
      fields?.abort();
      fields = new AbortController();
      editors.clear();
      clear(host);
    }
    if (!node) {
      const steps = handlers.getDocument().nodes || [];
      if (!steps.length) {
        host.append(emptyState('Step settings', 'Add a source to start building your pipeline.'));
        return;
      }
      // Keep this list bounded even when most of the graph is off screen.
      const limit = 6;
      host.append(h('div', { class: 'ed-panel-head' },
        h('h2', null, 'Select a step'),
        h('p', null, 'Edit its settings and preview its rows.')),
        h('div', { class: 'ed-shortcuts' }, steps.slice(0, limit).map(step => {
          const spec = kindOf(step.kind);
          return h('button', { type: 'button', class: 'ed-shortcut', onclick: () => handlers.onPick(step.id) },
            h('b', null, spec?.label || step.kind),
            h('span', { class: 'mono' }, handlers.tableLabel(step) ?? summary(step)));
        })),
        h('button', { type: 'button', class: 'btn', onclick: handlers.onFind },
          steps.length > limit ? 'Search all ' + steps.length + ' steps' : 'Find a step'));
      return;
    }
    const found = result && result.nodes[node.id];
    const feeders = handlers.wiredTo(node.id);
    columns = inputColumns(node, result, feeders);
    if (keep) {
      // Mixed forms (Join, Add a column) also have a plain control.
      for (const spec of kind.fields.filter(field => !isCode(field))) {
        const previous = host.querySelector('.ed-form > [data-field="' + spec.name + '"]');
        const issue = problems.find(entry => entry.node === node.id && entry.field === spec.name);
        if ((previous.querySelector('.error')?.textContent || '') !== (issue?.message || '')) {
          previous.replaceWith(fieldRow(spec, found));
          if (typing?.field === spec.name) putTheCaretBack(typing);
        }
      }
      host.querySelector('.ed-columns-in').replaceWith(columnsIn(feeders));
      for (const editor of editors.values()) editor.update(found);
      for (const message of host.querySelectorAll(':scope > .ed-problem')) message.remove();
    } else {
      host.append(h('div', { class: 'ed-panel-head' },
        h('h2', null, kind.label),
        h('p', null, kind.help)), columnsIn(feeders));
      const form = h('div', { class: 'ed-form' });
      for (const spec of kind.fields) form.append(fieldRow(spec, found));
      if (handlers.onOutput && ['streaming_table', 'materialized_view'].includes(node.kind) &&
          kindOf('streaming_table') && kindOf('materialized_view')) {
        const target = node.kind === 'streaming_table' ? 'materialized_view' : 'streaming_table';
        const owner = node.id;
        form.append(h('button', { class: 'btn sm', id: 'ed-switch-output', type: 'button',
          onclick: () => handlers.onOutput(owner, target) }, 'Change to ' + kindOf(target).label.toLowerCase()));
      }
      host.append(form);
    }
    const form = host.querySelector('.ed-form');
    const general = problems.filter(problem => problem.node === node.id && !kind.fields.some(field => field.name === problem.field));
    for (const problem of general) {
      form.after(h('p', { class: 'ed-problem ed-' + problem.severity }, problem.message, problem.suggestion ? h('span', null, ' · ' + problem.suggestion) : null));
    }
    if (found?.state === 'waiting' && !problems.some(problem => problem.node === node.id)) {
      form.after(h('p', { class: 'ed-problem ed-info' }, 'Waiting for input rows to determine the columns.'));
    }
    if (found && found.state === 'blocked') {
      form.after(h('p', { class: 'ed-problem ed-info' },
        'Not checked yet: an earlier step has a problem. Fix that one and this one is checked again.'));
    }

    if (!keep) host.append(h('div', { class: 'ed-panel-actions' },
      h('button', { class: 'btn ed-back', type: 'button', onclick: handlers.onEscape }, 'Back to step'),
      h('button', { class: 'btn', id: 'ed-preview-btn', onclick: () => handlers.onPreview(node.id) }, 'Show rows'),
      h('button', { class: 'btn danger', id: 'ed-delete-btn', onclick: () => handlers.onDelete(node.id) }, 'Delete step')));

    const previous = host.querySelector('.ed-columns-out');
    previous?.remove();
    if (found && found.columns && found.columns.length) {
      host.append(h('details', { class: 'ed-columns-out', open: previous?.open ?? !kind.inputs.length },
        h('summary', null, `Columns out (${found.columns.length})`),
        columnList(found.columns)));
    }
    if (!keep) putTheCaretBack(typing);
  }

  // Keep the selection when undo or a new validation result rebuilds a field.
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
    if (input.setSelectionRange && typing.start !== null && typing.start !== undefined) {
      input.setSelectionRange(typing.start, typing.end);
    }
    input.focus();
  }

  function columnsIn(wiredTo) {
    const kind = kindOf(node.kind);
    if (!kind.inputs.length) {
      return h('div', { class: 'ed-columns-in' },
        h('span', { class: 'ed-over' }, guidance[node.kind] || 'Show rows to check the source before adding a step.'));
    }
    const joined = node.kind === 'join';
    const code = kind.fields.filter(isCode);
    const target = code.length === 1 ? code[0].name : null;
    return h('div', { class: 'ed-columns-in ed-inputs' },
      h('div', { class: 'ed-columns-label' }, 'Inputs'),
      kind.inputs.map((port) => {
        const feeder = wiredTo[port.name];
        const source = result?.nodes[feeder?.id];
        return h('div', { class: 'ed-input' + (feeder ? '' : ' ed-input-open'), 'data-port': port.name },
          h('button', { class: 'btn sm', type: 'button', onclick: () => handlers.onConnect(port),
            'aria-label': 'Connect ' + port.label }, port.label + (feeder ? ' · Change' : ' · Connect')),
          feeder
            ? h('span', null, feeder.label)
            : h('span', { class: 'ed-input-hint' }, port.hint || 'Nothing is connected here yet.'),
          feeder && !source?.columns?.length ? h('span', { class: 'ed-over' },
            source?.state === 'error' || source?.state === 'blocked'
              ? 'Check this input to unlock its columns.' : 'Waiting for columns…') : null,
          joined && feeder && sideName(node, port, wiredTo) ? h('b', null, sideName(node, port, wiredTo)) : null,
          joined ? columnList(columns.filter(column => column.side === port.name), target) : null);
      }),
      guidance[node.kind] ? h('span', { class: 'ed-over' }, guidance[node.kind]) : null,
      !joined && columns.length ? h('div', { class: 'ed-columns-label' }, `Columns in (${columns.length})`) : null,
      !joined && columns.length ? columnList(columns, target) : null);
  }

  function columnList(columns, insert = null) {
    return h('div', { class: 'ed-chips' },
      columns.map(column => h(insert ? 'button' : 'span', { class: 'chip', title: column.name + ' is ' + column.type,
        type: insert ? 'button' : null,
        'aria-label': insert ? 'Insert ' + columnName(column) + ', ' + column.type : null,
        onclick: insert ? () => editors.get(insert).insert(column) : null },
        h('b', null, column.name), typeTag(column.type))));
  }

  // fieldRow builds one control from the registry's description of it.
  // Everything visual comes from the design system: field() for a plain
  // control, exprInput() for a monospace expression with a sigil and a
  // note that says what it works out to, or what is wrong with it.
  function fieldRow(spec, found) {
    const problem = problems.find((entry) => entry.node === node.id && entry.field === spec.name);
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
        placeholder: spec.placeholder || '',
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
        spec.placeholder ? h('option', { value: '' }, spec.placeholder) : null,
        spec.choices.map((choice) => h('option', { value: choice }, choice)));
      input.value = node.fields[spec.name] || spec.default || (spec.placeholder ? '' : spec.choices[0]);
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
      if (node.kind === 'join' && spec.name === 'kind') {
        const note = h('span', { class: 'help' }, joinHelp[input.value]);
        input.addEventListener('change', () => { note.textContent = joinHelp[input.value] || ''; });
        row.append(note);
      }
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
    if (isCode(spec)) {
      input.rows = codeRows[spec.type] || input.rows;
      const completion = attachCompletion(row, input, spec, columns);
      const expand = h('button', { class: 'btn sm ed-expand', type: 'button', 'aria-haspopup': 'dialog',
        'aria-label': 'Expand ' + spec.label, onclick: () => {
          completion.close();
          expanded = expandField({
            host: host.closest('.ed-page') || host, doc: handlers.getDocument(), node, spec,
            feeders: handlers.wiredTo(node.id), columns, input, guide: guidance[node.kind],
            onClose(value) {
              expanded = null;
              if (value !== undefined && value !== input.value) {
                input.value = value;
                handlers.onField(input.dataset.owner, spec.name, value, true);
              }
              expand.focus();
            },
          });
        } }, icon('fit'), 'Expand');
      const title = row.querySelector('label');
      const heading = h('div', { class: 'ed-field-heading' });
      title.replaceWith(heading);
      heading.append(title, expand);
      const message = row.querySelector('.expr-note');
      message.id = input.id + '-note';
      input.setAttribute('aria-describedby', message.id + ' ' + input.id + '-hint');
      function updateCode(current) {
        const issue = problems.find(entry => entry.node === node.id && entry.field === spec.name);
        const type = current?.field_types?.[spec.name];
        message.textContent = issue?.message || (type ? '→ ' + type : spec.help || '');
        message.classList.toggle('invalid', issue?.severity === 'error');
        input.setAttribute('aria-invalid', String(issue?.severity === 'error'));
        const box = row.querySelector('.expr');
        box.classList.toggle('invalid', issue?.severity === 'error');
        box.classList.toggle('ok', !issue && !!input.value);
        row.querySelector('.ed-problem')?.remove();
        const detail = issue && problemBox(issue, input, spec);
        if (detail) row.append(detail);
        completion.update(columns);
      }
      editors.set(spec.name, { update: updateCode, insert: completion.insert });
      updateCode(found);
      if (spec.type === 'expectations') {
        const list = h('ul', { class: 'ed-rule-list', 'aria-label': 'Rules' });
        const listRules = () => list.replaceChildren(...expectationRules(input.value).map(rule =>
          h('li', null, h('code', null, rule.name), ' ' + [rule.check, rule.action || 'keep the row and count it'].join(' · '))));
        listRules();
        input.addEventListener('input', listRules, { signal: fields.signal });
        row.append(list);
      }
    } else if (problem) {
      const message = row.querySelector('.error');
      if (problem.severity !== 'error') message.className = 'ed-problem ed-' + problem.severity;
      if (problem.suggestion) message.append(' · ' + problem.suggestion);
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
    if (problem && !isCode(spec)) {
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
    if (['projections', 'sql', 'expectations', 'table_options', 'read_options'].includes(spec.type)) return 'SQL';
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

  return {
    destroy() {
      expanded?.close();
      fields?.abort();
    },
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
      const refresh = nextNode === node && nextResult !== result;
      if (!refresh) expanded?.close();
      if (nextNode?.id !== node?.id) {
        browsing = null;
        host.scrollTop = 0;
      }
      node = nextNode;
      result = nextResult;
      problems = (nextResult && nextResult.problems) || [];
      draw(refresh);
      if (keepPath) host.querySelector('.ed-form details').open = true;
    },
    focusFirstField(narrow = false) {
      const first = (narrow && node?.kind === 'join' && host.querySelector('.expr-field')) ||
        host.querySelector('.ed-form [data-owner]') || host.querySelector('#ed-preview-btn');
      if (!first) return;
      first.focus();
      if (first.select) first.select();
      if (narrow) first.scrollIntoView({ block: 'center' });
    },
    node: () => node,
  };
}

function isCode(spec) {
  return ['projections', 'expression', 'column', 'columns', 'aggregates',
    'sql', 'expectations', 'table_options', 'read_options'].includes(spec.type);
}

// codeRows is the height of a text box that holds more than one line.
const codeRows = { projections: 4, sql: 8, expectations: 4, table_options: 3 };

const joinHelp = {
  inner: 'Keep matching pairs only.',
  left: 'Keep every left row. Missing right values become NULL.',
  right: 'Keep every right row. Missing left values become NULL.',
  full: 'Keep rows from both sides. Missing values become NULL.',
  semi: 'Keep left rows that have a match. Only the left columns come out.',
  anti: 'Keep left rows that have no match. Only the left columns come out.',
  cross: 'Pair every left row with every right row. Give no condition.',
};

const guidance = {
  read_files: 'Check the file format and column types in Show rows before filtering.',
  read_manual: 'Use Edit data to change cells or paste a new table with headers.',
  read_table: 'Check the full path when two tables share a name.',
  read_delta: 'Choose the root of the Delta table, which contains _delta_log.',
  read_kafka: 'Choose a connection profile, then enter the topic on that server.',
  join: 'In an empty condition, pick a left column and then a right one. Use AND for another pair.',
  filter: 'Write a condition without WHERE. Compare the result with the input or inspect dropped rows.',
  with_column: 'Set the name in New column. Leave AS out of the calculation.',
  select: 'Pick columns in output order. Use commas to separate their names.',
  project: 'Write the part after SELECT. Use * to keep the input columns and AS to name a calculation.',
  aggregate: 'Group by the columns that identify one result. Name each total with AS.',
  distinct: 'To compare fewer columns, put Pick columns before this step.',
  sql: 'Name the tables the query reads in the query itself. The editor keeps the query as you write it.',
  sql_statement: 'The editor keeps this statement as you write it and runs it with the rest of the pipeline.',
};
