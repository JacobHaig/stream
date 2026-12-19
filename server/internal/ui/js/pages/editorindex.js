// The Editor's front door: the pipeline files of the project, and a box
// to name a new one.
//
// The Editor is where a person writes pipelines. It shows no run state:
// no state, trigger or last update. Those are on each pipeline's page, so
// the two places never disagree. A pipeline the Editor cannot open is
// listed with the reason and a link to its page, so nothing that runs is
// missing here.

import { h, clear } from '../util.js';
import * as api from '../api.js';
import { icon, card, emptyState, typeahead, suggestFrom, table, pipelineLink, whenCell } from '../components.js';
import { editingMark } from '../editor/mark.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Editor' }]);
  const element = h('div', { class: 'ed-index' });
  element.append(h('div', { class: 'page-head' }, h('div', null,
    h('div', { class: 'ed-eyebrow' }, editingMark('Editor')),
    h('h1', null, 'Pipeline files'),
    h('div', { class: 'sub' }, 'Write and change SQL pipelines here. Save the SQL, then review and deploy it. To see how a pipeline runs, open its page under Pipelines.'))));
  if (api.FIXTURES) {
    element.append(card(null, emptyState('Recorded data', 'Open a project with stream serve to create and edit pipelines.')));
    return { el: element };
  }
  const files = h('div', { class: 'ed-index-list', id: 'ed-index-list' });
  const blocked = h('div', { class: 'ed-index-list', id: 'ed-index-blocked' });

  const source = ctx.query?.get('source');
  const canvasLink = name => '#/editor/' + encodeURIComponent(name) + (source ? '?source=' + encodeURIComponent(source) : '');
  if (source) element.append(h('div', { class: 'sub' }, 'Choose a pipeline to use ', h('b', null, source), ' as a source.'));

  const nameBox = h('input', {
    class: 'input', id: 'ed-new-name', placeholder: 'orders_by_country',
    autocomplete: 'off', spellcheck: 'false',
  });
  nameBox.addEventListener('input', () => nameBox.setCustomValidity(''));
  let listed = [];
  const open = () => {
    const name = nameBox.value.trim();
    if (!name) { nameBox.focus(); return; }
    if (/^[._]|[/\\]/.test(name)) {
      nameBox.setCustomValidity('Use a name without slashes that does not start with a dot or underscore.');
      nameBox.reportValidity();
      return;
    }
    const known = listed.find((item) => item.name === name);
    if (known && !known.editable) {
      nameBox.setCustomValidity('The editor cannot open ' + name + '. ' + known.reason);
      nameBox.reportValidity();
      return;
    }
    nameBox.setCustomValidity('');
    window.location.hash = canvasLink(name);
  };
  // Typing the name of a pipeline that is already here offers it, so the
  // same box starts a new pipeline or opens one. The list is added before
  // Enter is listened for, so Enter on a suggestion picks it first.
  typeahead(nameBox, {
    suggest: (text) => (text.trim()
      ? suggestFrom(listed.filter((item) => item.editable).map((item) => ({ value: item.name, detail: item.path || 'open on the canvas' })))(text)
      : null),
    onPick: () => open(),
  });
  nameBox.addEventListener('keydown', (event) => { if (event.key === 'Enter' && !event.defaultPrevented) open(); });

  element.append(card('Start a pipeline',
    h('div', { class: 'field' },
      h('label', { for: 'ed-new-name' }, 'Pipeline name'),
      h('div', { class: 'ed-new' },
        h('div', { class: 'ed-name-field' }, nameBox),
        h('button', { class: 'btn primary', id: 'ed-new-btn', onclick: open }, icon('arrow'), 'Open canvas')),
      h('div', { class: 'help' }, 'Use a new name for the SQL file or choose a pipeline from this project.'))));

  const filesCard = card('Pipeline files', files, { flush: true });
  const blockedCard = card('Not editable here', blocked, { hint: 'These pipelines run, but the editor cannot open them.' });
  blockedCard.hidden = true;
  element.append(filesCard, blockedCard);

  clear(files).append(h('div', { class: 'skeleton' }));
  try {
    const found = await api.get('/api/editor/pipelines');
    listed = (found && found.pipelines) || [];
  } catch {
    clear(files).append(emptyState('No project folder',
      'This server runs pipelines but has none to edit. Start it with a project folder to use the editor.'));
    return { el: element };
  }
  const editable = listed.filter((item) => item.editable);
  const others = listed.filter((item) => !item.editable);
  clear(files);
  if (!editable.length) {
    files.append(emptyState('No pipeline files yet',
      others.length ? 'The pipelines of this project cannot be opened here. See below for why.' : 'Name a pipeline above to start one.'));
  } else {
    files.append(table([
      { label: 'Pipeline', render: (item) => h('a', { class: 'ed-file-name', href: canvasLink(item.name) }, item.name) },
      { label: 'File', mono: true, render: (item) => item.path },
      { label: 'Last saved', render: (item) => (item.saved ? whenCell(Date.parse(item.saved)) : '—') },
      { label: 'Changes', render: (item) => changeText(item) },
      { label: '', render: (item) => h('a', { class: 'btn sm', href: canvasLink(item.name), 'aria-label': 'Open ' + item.name + ' on the canvas' }, 'Open') },
    ], editable, { records: true }));
  }
  if (others.length) {
    blockedCard.hidden = false;
    for (const item of others) {
      blocked.append(h('div', { class: 'ed-index-item ed-blocked' },
        h('div', null,
          h('b', null, item.deployed ? pipelineLink(item.name) : item.name),
          item.path ? h('span', { class: 'mono' }, ' ', item.path) : null,
          h('p', { class: 'ed-reason' }, item.reason)),
        item.deployed ? h('a', { class: 'btn sm', href: '#/pipeline/' + encodeURIComponent(item.name) }, 'View pipeline') : null));
    }
  }

  return { el: element };
}

// changeText says whether the file holds a change the service does not
// run yet. It is about the file, not about how the pipeline runs.
function changeText(item) {
  if (!item.deployed) return h('span', { class: 'ed-change' }, 'Not deployed');
  if (item.changed) return h('span', { class: 'ed-change' }, 'Changes not deployed');
  return h('span', { class: 'muted' }, 'Deployed');
}
