// The Editor's front door: the pipelines in the project folder, and a
// box to name a new one.
//
// Without it the Editor link opens a canvas for a pipeline called
// "untitled" with no way to see what is already there or to name what
// you are about to build, which is the wrong first thing to show someone
// who has never seen the tool.

import { h, clear } from '../util.js';
import * as api from '../api.js';
import { icon, card, emptyState, typeahead, suggestFrom } from '../components.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Editor' }]);
  const element = h('div', { class: 'ed-index' });
  element.append(h('div', { class: 'page-head' }, h('div', null,
    h('h1', null, 'Pipeline editor'),
    h('div', { class: 'sub' }, 'Select any step to preview its rows. Save the SQL, then review and deploy to run the pipeline.'))));
  if (api.FIXTURES) {
    element.append(card(null, emptyState('Recorded data', 'Open a project with stream serve to create and edit pipelines.')));
    return { el: element };
  }
  const list = h('div', { class: 'ed-index-list', id: 'ed-index-list' });

  const source = ctx.query?.get('source');
  const canvasLink = name => '#/editor/' + encodeURIComponent(name) + (source ? '?source=' + encodeURIComponent(source) : '');
  if (source) element.append(h('div', { class: 'sub' }, 'Choose a pipeline to use ', h('b', null, source), ' as a source.'));

  const nameBox = h('input', {
    class: 'input', id: 'ed-new-name', placeholder: 'orders_by_country',
    autocomplete: 'off', spellcheck: 'false',
  });
  nameBox.addEventListener('input', () => nameBox.setCustomValidity(''));
  const open = () => {
    const name = nameBox.value.trim();
    if (!name) { nameBox.focus(); return; }
    if (/^[._]|[/\\]/.test(name)) {
      nameBox.setCustomValidity('Use a name without slashes that does not start with a dot or underscore.');
      nameBox.reportValidity();
      return;
    }
    nameBox.setCustomValidity('');
    window.location.hash = canvasLink(name);
  };
  // Typing the name of a pipeline that is already here offers it, so the
  // same box starts a new pipeline or opens one. The list is added before
  // Enter is listened for, so Enter on a suggestion picks it first.
  let names = [];
  typeahead(nameBox, {
    suggest: (text) => (text.trim() ? suggestFrom(names.map((name) => ({ value: name, detail: 'open on the canvas' })))(text) : null),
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

  element.append(card('Pipelines in this project', list));

  clear(list).append(h('div', { class: 'skeleton' }));
  try {
    const found = await api.get('/api/editor/pipelines');
    clear(list);
    names = (found && found.pipelines) || [];
    if (!names.length) {
      list.append(emptyState('No saved pipelines',
        'Saved pipelines will appear here.'));
    } else {
      for (const name of names) {
        list.append(h('a', { class: 'ed-index-item', href: canvasLink(name) },
          h('b', null, name),
          h('span', null, found.live_pipelines?.includes(name) ? 'Live · Edit →' : 'Saved SQL · Open →')));
      }
    }
  } catch (failure) {
    clear(list).append(emptyState('No project folder',
      'This server runs pipelines but has none to edit. Start it with a project folder to use the editor.'));
  }

  return { el: element };
}
