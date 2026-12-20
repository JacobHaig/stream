// The Editor's mark: a pencil and the word "Editing". Every Editor page
// carries it, so a canvas of steps never reads as the pipeline view,
// which shows how a pipeline runs.

import { h, s } from '../util.js';

const PENCIL = 'M10.5 2.5l3 3L6 13H3v-3zM9 4l3 3';

export function pencil() {
  return s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: PENCIL }));
}

// editingMark is the label at the start of an Editor heading.
export function editingMark(text = 'Editing') {
  return h('span', { class: 'ed-mark' }, pencil(), text);
}
