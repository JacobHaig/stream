// The Editor's front door: the pipelines in the project folder, and a
// box to name a new one.
//
// Without it the Editor link opens a canvas for a pipeline called
// "untitled" with no way to see what is already there or to name what
// you are about to build, which is the wrong first thing to show someone
// who has never seen the tool.

import { h, clear } from '../util.js';
import * as api from '../api.js';
import { card, emptyState, typeahead, suggestFrom } from '../components.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Editor' }]);
  const element = h('div', { class: 'ed-index' });
  const list = h('div', { class: 'ed-index-list', id: 'ed-index-list' });

  const nameBox = h('input', {
    class: 'input', id: 'ed-new-name', placeholder: 'orders_by_country',
    autocomplete: 'off', spellcheck: 'false',
  });
  const open = () => {
    const name = nameBox.value.trim();
    if (!name) { nameBox.focus(); return; }
    window.location.hash = '#/editor/' + encodeURIComponent(name);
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
    h('div', { class: 'ed-new' },
      h('div', { class: 'field' },
        h('label', { for: 'ed-new-name' }, 'Name it'),
        nameBox,
        h('div', { class: 'help' }, 'The folder and the SQL file are named after this. Type the name of one that is already here to open it.')),
      h('button', { class: 'btn primary', id: 'ed-new-btn', onclick: open }, 'Open a canvas'))));

  element.append(card('Pipelines in this project', list));

  clear(list).append(h('div', { class: 'skeleton' }));
  try {
    const found = await api.get('/api/editor/pipelines');
    clear(list);
    names = (found && found.pipelines) || [];
    if (!names.length) {
      list.append(emptyState('Nothing here yet',
        'Name a pipeline above and draw it. Saving writes it into the project folder as SQL.'));
    } else {
      for (const name of names) {
        list.append(h('a', { class: 'ed-index-item', href: '#/editor/' + encodeURIComponent(name) },
          h('b', null, name),
          h('span', null, 'open on the canvas')));
      }
    }
  } catch (failure) {
    clear(list).append(emptyState('No project folder',
      'This server runs pipelines but has none to edit. Start it with a project folder to use the editor.'));
  }

  return { el: element };
}
