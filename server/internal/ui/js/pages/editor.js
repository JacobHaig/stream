// The Editor page: a palette, a canvas, a configuration panel, and the
// SQL the picture means.
//
// Every edit is checked by the real planner. The page sends the whole
// document to POST /api/editor/validate after a short pause in typing and
// draws what comes back on the step it belongs to: the columns that step
// produces, and any problem at the field and the characters it is about.

import { h, clear, debounce, pipelineHref } from '../util.js';
import * as api from '../api.js';
import { confirmDialog, highlightSQL, icon, toast } from '../components.js';
import { NODE_WIDTH, NODE_HEIGHT, setCatalog, kinds, nodeById, kindOf, editable, summary, tableName } from '../editor/model.js';
import { sourcePicker, tableInventory } from '../editor/sources.js';
import { attachLibrary } from '../editor/library.js';
import { commands } from '../editor/commands.js';
import { createCanvas } from '../editor/canvas.js';
import { reviewConflict } from '../editor/conflicts.js';
import { createChanges } from '../editor/changes.js';
import { createPanel } from '../editor/panel.js';
import { createPreview } from '../editor/preview.js';
import { editingMark } from '../editor/mark.js';

export async function mount(ctx) {
  const pipeline = ctx.args.pipeline || ctx.query.get('pipeline') || 'untitled';
  ctx.setCrumbs([{ label: 'Editor', href: '#/editor' }, { label: pipeline, level: 'editor' }]);

  if (api.FIXTURES) {
    return { el: h('div', { class: 'empty-state' }, 'Open a live project to edit this pipeline.') };
  }
  const catalog = await api.get('/api/editor/catalog');
  setCatalog(catalog);
  let live = catalog.live_pipelines?.includes(pipeline) ?? !!catalog.deployable;
  // Saving and deploying need the editor role on this pipeline; a caller
  // without it can still look, validate and preview.
  const mayEdit = api.can('editor', pipeline);
  const writable = () => editable() && mayEdit;
  const deployable = writable() && (catalog.deploy_targets
    ? (Object.hasOwn(catalog.deploy_targets, pipeline) || (!live && catalog.discover))
    : catalog.deployable === true);
  const documentPath = '/api/editor/document/' + encodeURIComponent(pipeline);
  let loaded;
  try {
    loaded = await api.get(documentPath);
  } catch (error) {
    if (error.status !== 422) throw error;
    return { el: cannotOpen(pipeline, error.message, live) };
  }
  const { revision: opened = '', path: filePath = pipeline + '/' + pipeline + '.sql', ...document } = loaded;
  const guidance = !editable()
    ? (catalog.project ? 'Read only. Open the service locally or ask the operator to configure an access token.' : 'Start stream serve in a project folder to save changes.')
    : !mayEdit ? 'Read only. ' + api.whyNot('editor', pipeline)
    : !deployable ? (!live && catalog.configured
      ? 'Save SQL, add ' + filePath + ' to the project’s pipeline list, then restart stream serve.'
      : 'Live deployment requires a running service and a repeatable, single-file SQL pipeline. Save SQL and restart to load it.')
    : '';
  let revision = opened;
  let savedText = JSON.stringify(document);
  let saving = false;
  let incoming = null;
  let destroyed = false;

  const el = h('div', { class: 'ed-page' });
  const status = h('span', { class: 'ed-status', id: 'ed-status', role: 'status' }, '');
  const health = h('button', { class: 'badge', id: 'ed-health', disabled: true }, '');
  const trouble = h('span', { class: 'ed-trouble', id: 'ed-trouble' }, '');
  const saveButton = h('button', { class: 'btn primary', id: 'ed-save-btn', title: 'Write the project file without starting an update' }, icon('save'), 'Save as SQL');
  // The heading says this is the writing tool: the pipeline view, with
  // how the pipeline runs, is one link away.
  const bar = h('div', { class: 'toolbar' },
    h('h1', { class: 'ed-title' }, editingMark(), h('span', { class: 'ed-level' }, 'pipeline'), h('strong', null, pipeline)),
    h('span', { class: 'ed-file mono', title: 'The SQL file this canvas saves' }, filePath),
    health, trouble, status,
    h('span', { class: 'spacer' }),
    h('button', { class: 'btn', title: 'Ctrl+K · Add, find and edit steps', onclick: () => openCommands() }, 'Commands'),
    h('button', { class: 'btn', id: 'ed-undo-btn', title: 'Ctrl+Z' }, icon('undo'), 'Undo'),
    h('button', { class: 'btn', id: 'ed-redo-btn', title: 'Ctrl+Shift+Z' }, icon('redo'), 'Redo'),
    h('button', { class: 'btn', id: 'ed-tidy-btn', title: 'Lay the steps out in the order rows flow' }, icon('tidy'), 'Tidy'),
    h('button', { class: 'btn', id: 'ed-fit-btn' }, icon('fit'), 'Fit'),
    saveButton);

  const palette = h('div', { class: 'ed-palette', id: 'ed-palette' });
  const stage = h('div', { class: 'ed-canvas', id: 'ed-canvas' });
  const narrow = window.matchMedia('(max-width: 1050px)');
  const editStep = h('button', { class: 'btn primary', type: 'button', id: 'ed-edit-step', hidden: true,
    onclick: editSelection });
  const navigation = h('div', { class: 'ed-step-nav' },
    h('button', { class: 'btn', type: 'button', id: 'ed-find-step', onclick: () => openCommands('find') }, 'Find step'),
    editStep);
  const panelHost = h('div', { class: 'ed-panel', id: 'ed-panel' });
  const bottom = h('div', { class: 'ed-bottom', id: 'ed-bottom', hidden: true });

  // ---- panels that fold away ------------------------------------------

  // The palette, the step's panel and the SQL and rows below the canvas
  // each fold away, so a long pipeline can have the whole width. Which
  // ones are folded is remembered between visits.
  const FOLDED_KEY = 'stream.editor.folded';
  const folded = readFolded();
  function readFolded() {
    try { return JSON.parse(window.localStorage.getItem(FOLDED_KEY)) || {}; } catch { return {}; }
  }
  function setFolded(name, value) {
    folded[name] = value;
    try { window.localStorage.setItem(FOLDED_KEY, JSON.stringify(folded)); } catch { /* private mode keeps it for this visit */ }
  }

  // dock wraps a side panel with a head that names it and a button that
  // folds it. A folded dock is a narrow strip holding only the button.
  function dock(name, side, title, body) {
    const toggle = h('button', { class: 'btn ghost sm ed-dock-toggle', type: 'button', id: 'ed-toggle-' + name,
      'aria-controls': body.id });
    const wrapper = h('div', { class: 'ed-dock ed-dock-' + side, 'data-dock': name },
      h('div', { class: 'ed-dock-head' }, h('span', null, title), toggle), body);
    body.classList.add('ed-dock-body');
    const paint = () => {
      const shut = !!folded[name];
      wrapper.classList.toggle('ed-folded', shut);
      el.classList.toggle('ed-folded-' + name, shut);
      toggle.setAttribute('aria-expanded', String(!shut));
      toggle.setAttribute('aria-label', (shut ? 'Show ' : 'Hide ') + title.toLowerCase());
      toggle.title = (shut ? 'Show ' : 'Hide ') + title.toLowerCase();
      const pointsLeft = (side === 'left') !== shut;
      toggle.textContent = pointsLeft ? '«' : '»';
    };
    toggle.addEventListener('click', () => { setFolded(name, !folded[name]); paint(); });
    paint();
    return { el: wrapper, open() { if (folded[name]) { setFolded(name, false); paint(); } } };
  }

  const paletteDock = dock('palette', 'left', 'Palette', palette);
  const panelDock = dock('panel', 'right', 'Step', panelHost);
  const download = h('button', { class: 'btn primary', onclick: downloadDraft }, 'Download draft');
  const compare = h('button', { class: 'btn', id: 'ed-compare-btn', onclick: () => recover(false) }, 'Compare edits');
  const reload = h('button', { class: 'btn', onclick: () => recover(true) }, 'Reload saved version');
  const recoveryError = h('div', { role: 'alert' });
  const conflictTitle = h('strong');
  const conflict = h('div', { class: 'warn-box', role: 'alert', hidden: true },
    h('div', null, conflictTitle,
      'Your draft is still here. Compare edits to keep changes from both versions.', recoveryError),
    h('div', { class: 'row', style: { flexWrap: 'wrap' } }, download, compare, reload));
  el.append(bar, conflict, h('div', { class: 'ed-body' }, paletteDock.el, h('div', { class: 'ed-middle' }, stage, navigation, bottom), panelDock.el));

  // ---- palette -------------------------------------------------------

  const sourceModes = new Map([
    ['read_table', 'catalog'], ['read_manual', 'manual'], ['read_kafka', 'kafka'], ['read_delta', 'delta'],
  ]);
  const browse = kinds().some(kind => sourceModes.has(kind.name));
  if (browse) palette.append(h('button', { class: 'btn primary', id: 'ed-add-source',
    onclick: () => openSources() }, icon('plus'), 'Add source'));

  function placeStep(kind, fields) {
    const view = canvas.state.view;
    const previous = nodeById(canvas.state.doc, canvas.state.selected);
    const node = canvas.place(kind,
      previous ? previous.position.x + NODE_WIDTH + 64 : (stage.clientWidth / 2 - view.panX) / view.zoom - NODE_WIDTH / 2,
      previous ? previous.position.y : (stage.clientHeight / 2 - view.panY) / view.zoom - NODE_HEIGHT / 2, fields);
    canvas.focus(node.id);
  }

  const groups = [['source', 'Sources'], ['transform', 'Transforms'], ['sink', 'Outputs']];
  for (const [group, label] of groups) {
    const list = kinds().filter((kind) => kind.group === group);
    if (!list.length) continue;
    palette.append(h('div', { class: 'ed-palette-head' }, label));
    for (const kind of list) {
      const chip = h('button', {
        class: 'ed-tool ed-tool-' + group, 'data-kind': kind.name, type: 'button',
        title: kind.help,
      }, icon(group), h('b', null, kind.label), h('i', null, kind.help));
      if (sourceModes.has(kind.name)) {
        chip.classList.add('ed-picker-tool');
        chip.addEventListener('click', () => openSources({ mode: sourceModes.get(kind.name) }));
        palette.append(chip);
        continue;
      }
      chip.addEventListener('pointerdown', (event) => startPaletteDrag(event, kind.name));
      chip.addEventListener('click', () => placeStep(kind.name));
      palette.append(chip);
    }
  }

  // A step is dragged out of the palette and dropped where it belongs.
  // A click places it beside the selection, just like Enter or a tap.
  let ghost = null;
  function startPaletteDrag(event, kindName) {
    if (event.pointerType === 'touch') return;
    event.preventDefault();
    ghost = h('div', { class: 'ed-ghost' }, kindOf(kindName).label);
    window.document.body.append(ghost);
    moveGhost(event);
    const move = (moveEvent) => moveGhost(moveEvent);
    const drop = (upEvent) => {
      window.removeEventListener('pointermove', move);
      window.removeEventListener('pointerup', drop);
      window.removeEventListener('pointercancel', drop);
      if (ghost) { ghost.remove(); ghost = null; }
      if (upEvent.type === 'pointercancel') return;
      const box = stage.getBoundingClientRect();
      if (upEvent.clientX >= box.left && upEvent.clientX <= box.right &&
          upEvent.clientY >= box.top && upEvent.clientY <= box.bottom) {
        const view = canvas.state.view;
        canvas.place(kindName,
          (upEvent.clientX - box.left - view.panX) / view.zoom - 104,
          (upEvent.clientY - box.top - view.panY) / view.zoom - 34);
      }
    };
    window.addEventListener('pointermove', move);
    window.addEventListener('pointerup', drop);
    window.addEventListener('pointercancel', drop);
  }
  function moveGhost(event) {
    if (!ghost) return;
    ghost.style.left = event.clientX + 12 + 'px';
    ghost.style.top = event.clientY + 12 + 'px';
  }

  // ---- canvas and panel ----------------------------------------------

  const tables = tableInventory(pipeline, () => {
    for (const node of canvas.state.doc.nodes) {
      if (node.kind === 'read_table') canvas.drawNode(node);
    }
    panel.refreshTableLabel();
  });
  const canvas = createCanvas(stage, document, {
    tableLabel: tables.label,
    onStatus: say,
    onChange(what) { say(what); schedule(); },
    onSelect(id) {
      const step = id ? nodeById(canvas.state.doc, id) : null;
      syncNavigation();
      editStep.hidden = !step;
      editStep.textContent = step ? 'Edit ' + kindOf(step.kind).label : '';
      panel.show(step, lastResult);
      // Only selection changes the open tab. Editing and late responses
      // leave the user's SQL, Changes or folded panel alone.
      if (rows.select(step) && step && tab === 'sql') {
        tab = 'rows';
        drawBottom();
      }
    },
    onOpenPanel: editSelection,
    onTap(pointer) {
      if (!folded.bottom && tab === 'changes') show('rows');
      if (pointer === 'touch' && narrow.matches) navigation.scrollIntoView({ block: 'nearest' });
    },
  });

  function editSelection() {
    panelDock.open();
    panel.focusFirstField(narrow.matches);
  }

  function returnToStep() {
    canvas.focus(canvas.state.selected);
    revealSelection();
  }

  function revealSelection() {
    if (narrow.matches) canvas.readSelection();
    stage.scrollIntoView({ block: narrow.matches ? 'center' : 'nearest' });
  }

  function onField(id, field, value, isolated = false) {
    const node = nodeById(canvas.state.doc, id);
    // Moving focus to Changes can fire change after the last input.
    // A duplicate notification must not cancel the check we just started.
    if (!node || node.fields[field] === value) return;
    canvas.recordField(id, field, node.fields[field], isolated);
    node.fields[field] = value;
    canvas.drawNode(node);
    schedule();
  }

  const panel = createPanel(panelHost, {
    getDocument: () => canvas.state.doc,
    tableLabel: tables.label,
    onSource: editing => openSources({ editing, mode: sourceModes.get(editing.kind) }),
    onField,
    onPreview: preview,
    onOutput: canvas.changeOutput,
    onFind: () => openCommands('find'),
    onPick(id) {
      canvas.focus(id);
      if (narrow.matches) editSelection();
    },
    onDelete(id) { canvas.select(id); canvas.deleteSelected(); },
    onEscape: returnToStep,
    onConnect(port) { openCommands('input', port); },
    // wiredTo names, per input port, the step wired to it, and the name
    // of the table it is when SQL can name it: an output, or a table
    // read by name.
    wiredTo(id) {
      const named = {};
      for (const edge of canvas.state.doc.edges) {
        if (edge.to !== id) continue;
        const from = nodeById(canvas.state.doc, edge.from);
        named[edge.to_port] = { id: edge.from, label: stepName(from), table: tableName(from) };
      }
      return named;
    },
  });

  function openSources(options) {
    sourcePicker(el, pipeline, {
      onTables: tables.replace,
      output: name => canvas.state.doc.nodes.find(node => kindOf(node.kind)?.group === 'sink' &&
        node.fields.name?.trim().toLowerCase() === name.toLowerCase()),
      focus(node) {
        canvas.focus(node.id);
        stage.scrollIntoView({ block: 'nearest' });
        say('Add a transform to connect it to ' + node.fields.name + '.');
      },
      apply(kind, fields, editing) {
        if (editing) {
          for (const [key, value] of Object.entries(fields)) onField(editing.id, key, value);
          panel.show(editing, lastResult);
          canvas.focus(editing.id);
        } else placeStep(kind, fields);
        panelDock.open();
        if (kind === 'read_files' && !fields.folder) {
          panelHost.querySelector('#ed-browse-btn')?.click();
          panel.focusFirstField();
        } else stage.scrollIntoView({ block: 'nearest' });
      },
    }, options);
  }

  const start = h('button', { class: 'btn ed-start', onclick: () => {
    if (browse) return openSources();
    paletteDock.open();
    palette.querySelector('.ed-tool')?.click();
  } }, icon('plus'), 'Add a source');
  stage.append(start);
  canvas.draw();
  canvas.home();
  panel.show(null, null);

  bar.querySelector('#ed-undo-btn').addEventListener('click', () => canvas.undo());
  bar.querySelector('#ed-redo-btn').addEventListener('click', () => canvas.redo());
  bar.querySelector('#ed-tidy-btn').addEventListener('click', () => canvas.tidy());
  bar.querySelector('#ed-fit-btn').addEventListener('click', () => canvas.fit());
  saveButton.addEventListener('click', () => save(false));
  saveButton.disabled = !writable();
  if (!writable()) saveButton.title = guidance;
  if (!mayEdit) saveButton.dataset.needsRole = 'editor';
  const nextStep = h('div', { class: 'ed-next', id: 'ed-next', role: 'status' });
  bar.after(nextStep);
  function guide() {
    if (guidance) nextStep.textContent = guidance;
    else if (!canvas.state.doc.nodes.length) nextStep.textContent = 'Add a source, connect a transformation if needed, then add a named output.';
    else if (!canvas.state.doc.nodes.some(node => kindOf(node.kind)?.group === 'sink'))
      nextStep.textContent = 'Connect the last step to an output. Choose a materialized view for joins or changing results.';
    else if (!revision) nextStep.textContent = 'Save as SQL first. Review & deploy will show what changes before you run it.';
    else nextStep.textContent = 'Save as SQL writes the project file. Review & deploy checks changes before you start an update.';
    if (live) nextStep.append(' ', h('a', { href: pipelineHref(pipeline) }, 'View pipeline →'));
  }
  guide();

  // ---- validation ----------------------------------------------------

  let lastResult = null;
  attachLibrary(palette, { add: placeStep, columns: () => lastResult?.nodes?.[canvas.state.selected]?.columns || [] });
  let validation;
  let generation = 0;

  async function validate() {
    if (destroyed) return;
    const checking = generation;
    validation?.abort();
    validation = new AbortController();
    try {
      const result = await api.post('/api/editor/validate', { document: canvas.state.doc }, { signal: validation.signal });
      if (destroyed || checking !== generation) return;
      for (const issue of result.problems) {
        const input = issue.input && nodeById(canvas.state.doc, issue.input);
        if (input) issue.input = stepName(input);
        // Only translate generated operator references. Column names,
        // quoted values and replacement text must stay verbatim.
        issue.message = issue.message.replace(/(materialized view|streaming table) (n_[a-zA-Z0-9_]+)\b/g,
          (text, prefix, id) => {
            const step = nodeById(canvas.state.doc, id);
            return step && kindOf(step.kind)?.group === 'transform' ? stepName(step) : text;
          });
      }
      lastResult = result;
      canvas.setValidation(result);
      panel.show(canvas.state.selected ? nodeById(canvas.state.doc, canvas.state.selected) : null, result);
      showHealth(result);
      showSQL(result.sql);
    } catch (error) {
      if (destroyed || checking !== generation) return;
      health.textContent = 'Check failed';
      say('Could not check the pipeline: ' + error.message);
    }
  }
  const validateSoon = debounce(validate, 180);
  function schedule() {
    syncNavigation();
    guide();
    ++generation;
    validation?.abort();
    health.disabled = true;
    health.className = 'badge sem-waiting';
    health.textContent = 'Checking…';
    health.title = '';
    clear(trouble);
    rows.edit();
    changes.invalidate();
    validateSoon();
  }

  function showHealth(result) {
    const errors = result.problems.filter(problem => problem.severity === 'error');
    const warnings = result.problems.filter(problem => problem.severity === 'warning');
    const wrong = errors.length ? errors : warnings;
    const waiting = Object.keys(result.nodes).filter(id => result.nodes[id].state === 'waiting');
    clear(health);
    health.hidden = !canvas.state.doc.nodes.length && !wrong.length;
    health.className = 'badge ' + (errors.length ? 'sem-error' : warnings.length ? 'sem-warning' : waiting.length ? 'sem-waiting' : 'sem-ok');
    health.append(wrong.length
      ? `${wrong.length} ${errors.length ? 'problem' : 'warning'}${wrong.length === 1 ? '' : 's'}`
      : waiting.length ? 'Waiting for input' : `${canvas.state.doc.nodes.length} valid step${canvas.state.doc.nodes.length === 1 ? '' : 's'}`);
    health.title = wrong.length
      ? wrong.map((problem) => problem.message).join('\n')
      : `checked in ${result.took_ms.toFixed(2)} ms`;

    // A problem the planner could not place on a step would otherwise be
    // a count with nowhere to click. Say it in words next to the count,
    // and let the count itself jump to the first step that is wrong.
    clear(trouble);
    const loose = wrong.filter((problem) => !problem.node);
    if (loose.length) {
      trouble.append(loose[0].message + (loose.length > 1 ? ` (and ${loose.length - 1} more)` : ''));
    }
    const placed = wrong.find(problem => problem.node) || (waiting.length ? { node: waiting[0] } : null);
    health.disabled = !placed;
    health.onclick = placed ? () => {
      canvas.focus(placed.node);
      panelDock.open();
      const field = [...panelHost.querySelectorAll('[data-owner]')].find(control => control.dataset.field === placed.field);
      if (field) {
        field.focus();
        if (placed.span && field.selectionStart != null) field.setSelectionRange(...placed.span);
      } else panelHost.scrollIntoView({ block: 'nearest' });
    } : null;
    health.style.cursor = placed ? 'pointer' : '';
  }

  // ---- the SQL, and the rows -----------------------------------------

  const sqlBox = h('pre', { class: 'ed-sql code', id: 'ed-sql' });
  const stepSQL = h('pre', { class: 'ed-sql code', id: 'ed-step-sql' }, '-- Select a step to see its query');
  const rows = createPreview({ document: () => canvas.state.doc, label: stepName,
    onSQL(text) { stepSQL.innerHTML = highlightSQL(text); },
  });
  rows.el.id = 'ed-rows';
  let tab = 'sql';
  const changes = createChanges(canvas, () => {
    show('changes');
    // On a phone the panel starts below the fold. Leave room for the
    // results to grow without scrolling again when a slow check returns.
    changes.el.focus({ preventScroll: true });
    bottom.scrollIntoView({ block: narrow.matches ? 'center' : 'nearest' });
  }, deployable ? {
    deploy: () => save(true),
    savedOnce: () => !!revision,
    saveFirst: async () => {
      await save(false);
      if (!destroyed && revision && !dirty() && conflict.hidden) changes.button.click();
    },
    saved: () => JSON.parse(savedText),
    conflicted: () => !conflict.hidden,
  } : null);
  saveButton.after(changes.button);
  if (deployable) {
    changes.button.replaceChildren(icon('compare'), 'Review & deploy');
    changes.button.classList.add('primary');
    saveButton.classList.remove('primary');
  }
  const openCommands = commands(el, canvas, {
    add: kind => palette.querySelector('[data-kind="' + kind.name + '"]').click(),
    check: () => changes.button.click(),
    save: () => saveButton.click(),
    edit: editSelection,
    reveal: revealSelection,
    preview,
  });
  function shortcut(event) {
    if (!(event.ctrlKey || event.metaKey) || event.isComposing || destroyed || el.querySelector('dialog[open]')) return;
    const key = event.key.toLowerCase();
    if (key === 's' && writable()) {
      event.preventDefault();
      if (!event.repeat) saveButton.click();
      return;
    }
    if (key === 'k' || key === 'f') {
      event.preventDefault();
      openCommands(key === 'k' ? 'commands' : 'find');
    } else if (key === 'z' && el.contains(event.target) && !stage.contains(event.target)) {
      event.preventDefault();
      if (event.shiftKey) canvas.redo(); else canvas.undo();
    }
  }
  window.addEventListener('keydown', shortcut);
  el.addEventListener('keydown', (event) => {
    if (event.target.closest('dialog') || event.key !== 'Enter' || !(event.ctrlKey || event.metaKey)) return;
    event.preventDefault();
    event.stopPropagation();
    if (!event.repeat) changes.button.click();
  }, true);
  function stepButton(offset, name, arrow) {
    return h('button', { type: 'button', class: 'ed-neighbor', title: name, 'aria-label': name,
      onclick() {
        const id = canvas.adjacent(offset);
        if (!id) return;
        canvas.focus(id);
        if (tab !== 'step' && tab !== 'rows') show('rows');
      } }, arrow);
  }
  const previous = stepButton(-1, 'Previous step', '←');
  const nextStepButton = stepButton(1, 'Next step', '→');
  function syncNavigation() {
    previous.disabled = !canvas.adjacent(-1);
    nextStepButton.disabled = !canvas.adjacent(1);
  }
  syncNavigation();
  const panels = { sql: sqlBox, step: stepSQL, rows: rows.el, changes: changes.el };
  function show(next) {
    tab = next;
    setFolded('bottom', false);
    drawBottom();
    bottom.scrollTop = 0;
  }
  function drawBottom() {
    clear(bottom);
    bottom.hidden = false;
    const shut = !!folded.bottom;
    el.classList.toggle('ed-folded-bottom', shut);
    const toggle = shut ? 'Show the SQL, rows and changes' : 'Hide the SQL, rows and changes';
    bottom.append(h('div', { class: 'tabs' },
      Object.entries({ rows: 'Rows', step: 'Step SQL', sql: 'Pipeline SQL', changes: 'Changes' }).map(([key, title]) =>
        h('button', { class: tab === key && !shut ? 'on' : '', id: 'ed-tab-' + key, onclick: () => show(key) }, title)),
      h('span', { class: 'spacer' }),
      shut ? null : previous, shut ? null : nextStepButton,
      h('button', { class: 'btn ghost sm ed-dock-toggle', type: 'button', id: 'ed-toggle-bottom',
        'aria-expanded': String(!shut), title: toggle, 'aria-label': toggle,
        onclick: () => { setFolded('bottom', !shut); drawBottom(); } }, shut ? '˄' : '˅')));
    if (!shut) bottom.append(panels[tab]);
  }
  function showSQL(text) {
    sqlBox.innerHTML = highlightSQL(text || '-- Add steps to generate SQL');
    if (bottom.hidden) drawBottom();
  }

  function preview() {
    show('rows');
    rows.retry();
    bottom.scrollIntoView({ block: 'nearest' });
  }

  // stepName is what the rows panel calls a step: what it is and what it
  // does, as the canvas draws it, so two filters are never both "Filter".
  // A long summary keeps its end, which for a folder is the part that
  // tells two sources apart.
  function stepName(step) {
    const kind = step && kindOf(step.kind);
    if (!kind) return null;
    const said = tables.label(step) ?? summary(step);
    return kind.label + ': ' + (said.length > 40 ? '…' + said.slice(-39) : said);
  }

  // ---- saving --------------------------------------------------------

  function dirty() { return JSON.stringify(canvas.state.doc) !== savedText; }

  function warnBeforeLeaving(event) {
    if (!dirty()) return;
    event.preventDefault();
    event.returnValue = true;
  }
  window.addEventListener('beforeunload', warnBeforeLeaving);

  function showConflict(message = 'This pipeline changed on disk.') {
    conflictTitle.textContent = message + ' ';
    conflict.hidden = false;
    saveButton.disabled = true;
    changes.invalidate('Compare edits or reload the saved version before deploying.');
    say(message);
  }

  async function recover(discard) {
    compare.disabled = reload.disabled = true;
    recoveryError.textContent = '';
    try {
      const response = await api.get(documentPath);
      if (destroyed) return;
      const { revision: latest = '', path: _path, ...saved } = response;
      if (saved.pipeline !== pipeline || saved.schema_version !== document.schema_version ||
          !Array.isArray(saved.nodes) || !Array.isArray(saved.edges) || (!latest && saved.nodes.length)) {
        throw Error('Could not verify the saved document.');
      }
      const snapshot = JSON.stringify(canvas.state.doc);
      async function apply(next, active) {
        const current = await api.get(documentPath);
        if (destroyed || !active()) return;
        if ((current.revision || '') !== latest || snapshot !== JSON.stringify(canvas.state.doc)) {
          throw Error('The file or draft changed again. Close this comparison and try again.');
        }
        const selected = canvas.state.selected;
        revision = latest;
        savedText = JSON.stringify(saved);
        conflict.hidden = true;
        saveButton.disabled = false;
        lastResult = null;
        clear(sqlBox);
        canvas.setDocument(next);
        tables.refresh(next);
        canvas.select(nodeById(next, selected)?.id || null);
        if (!canvas.state.selected) canvas.home();
        schedule();
        changes.invalidate('Check changes again before deploying.');
        say(dirty() ? 'Draft updated. Your changes are unsaved.' : 'Loaded the saved version.');
        requestAnimationFrame(() => { if (!destroyed) saveButton.focus(); });
      }
      if (discard) {
        if (dirty() && !await confirmDialog('Reload saved pipeline?',
          'This discards your unsaved edits and resets undo history.', 'Reload', true)) return;
        await apply(saved, () => true);
      } else {
        reviewConflict(el, JSON.parse(savedText), JSON.parse(snapshot), saved, apply);
      }
    } catch (error) {
      recoveryError.textContent = 'Your draft is unchanged. ' + error.message;
    } finally {
      compare.disabled = reload.disabled = false;
    }
  }

  async function downloadDraft() {
    const draft = JSON.stringify(canvas.state.doc, null, 2);
    let sql;
    try {
      const result = await api.post('/api/editor/validate', { document: JSON.parse(draft) });
      if (!result.problems?.length) sql = result.sql;
    } catch {
      // The canvas can still be recovered when the server is offline.
    }
    const url = URL.createObjectURL(new Blob([sql || draft], { type: sql ? 'text/plain' : 'application/json' }));
    const filename = pipeline + '-draft.' + (sql ? 'sql' : 'json');
    const link = h('a', { href: url, download: filename });
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 30000);
    if (!sql) toast('SQL unavailable. Downloaded the canvas as JSON.');
  }

  async function save(deploy) {
    if (destroyed || saving || !conflict.hidden || !writable()) return;
    const submitted = JSON.stringify(canvas.state.doc);
    if (deploy && (!deployable || !changes.checked(submitted))) return;
    saving = true;
    saveButton.disabled = reload.disabled = true;
    changes.busy(true);
    try {
      if (deploy) {
        changes.prepare();
        // Moving focus can commit a pending field edit.
        if (!changes.checked(JSON.stringify(canvas.state.doc))) return;
      } else {
        changes.invalidate('Check changes again after saving.');
      }
      const saved = await api.post(deploy ? '/api/editor/deploy' : '/api/editor/save', {
        document: canvas.state.doc, base_revision: revision,
      });
      if (destroyed) return;
      if (!saved.revision || !saved.path || (deploy && (saved.pipeline !== pipeline ||
          typeof saved.update_id !== 'string' || !/^[1-9][0-9]*$/.test(saved.update_id)))) {
        throw new Error('Unexpected response. Verify the saved version before retrying.');
      }
      revision = saved.revision;
      savedText = submitted;
      const message = deploy ? 'Deployed ' + pipeline + '. Update #' + saved.update_id + '.' : 'Saved ' + saved.path;
      toast(message);
      say(dirty() ? 'Newer edits are unsaved' : message);
      if (!dirty()) showSQL(saved.sql);
      if (deploy) {
        live = true;
        changes.accepted(saved);
      }
      guide();
    } catch (error) {
      if (destroyed) return;
      if (error.status === 412) {
        showConflict();
        if (deploy) changes.failed(error);
        download.focus();
      } else if (deploy) {
        changes.failed(error);
        say('Deployment not confirmed. See Changes.');
      } else if (error.status === 409) {
        say(error.message);
        toast(error.message, true);
      } else if (!error.status || error.status >= 500) {
        showConflict('Save not confirmed. Compare with disk before retrying.');
        recoveryError.textContent = error.message;
        download.focus();
      } else toast('Could not save: ' + error.message, true);
    } finally {
      saving = false;
      changes.busy(false);
      saveButton.disabled = !conflict.hidden;
      reload.disabled = false;
      if (incoming && incoming !== revision && conflict.hidden) showConflict();
      incoming = null;
    }
  }

  function say(text) { status.textContent = text; }

  // ---- live ----------------------------------------------------------

  const events = editable() && !api.token() ? new EventSource('/api/editor/events') : null;
  if (events) {
    events.addEventListener('saved', (event) => {
      const data = JSON.parse(event.data);
      if (data.pipeline !== pipeline || data.revision === revision) return;
      if (saving) incoming = data.revision;
      else showConflict();
    });
  }

  tables.refresh(document);
  validate();
  const search = ctx.query?.get('source');
  if (browse && search) requestAnimationFrame(() => {
    if (!destroyed && el.isConnected) openSources({ search });
  });

  return {
    el,
    destroy() {
      destroyed = true;
      window.removeEventListener('beforeunload', warnBeforeLeaving);
      window.removeEventListener('keydown', shortcut);
      validation?.abort();
      tables.destroy();
      panel.destroy?.();
      canvas.destroy();
      rows.destroy();
      changes.destroy();
      events?.close();
    },
  };
}

// cannotOpen is the page for a pipeline the editor cannot open: a Go
// pipeline, several SQL files, or SQL the canvas cannot draw. It says why
// and where to go instead. It is never an empty canvas, because a save
// from there would make a second copy of a running pipeline.
function cannotOpen(pipeline, reason, live) {
  return h('div', { class: 'ed-blocked-page' },
    h('div', { class: 'page-head' }, h('div', null,
      h('div', { class: 'ed-eyebrow' }, editingMark()),
      h('h1', null, pipeline))),
    h('div', { class: 'warn-box', role: 'alert' },
      h('div', null, h('b', null, 'The editor cannot open this pipeline. '), reason)),
    h('p', null, 'Change it in its own files. The canvas opens a pipeline that has one SQL file, named after the pipeline, that it can draw.'),
    h('div', { class: 'row' },
      live ? h('a', { class: 'btn primary', href: pipelineHref(pipeline) }, 'View pipeline') : null,
      h('a', { class: 'btn', href: '#/editor' }, 'All pipeline files')));
}
