// One sample supplies Rows, Compare, Profile and Dropped. Invalidate it
// immediately, even when we wait for the user to finish typing before
// reading again. The inspector aborts the request and ignores late answers.
import { h } from '../util.js';
import { post } from '../api.js';
import { inspector } from '../inspect.js';
import { inputPorts, nodeById } from './model.js';

export function createPreview({ document, label, onSQL }) {
  let selected = null;
  let timer;
  const limit = h('select', { class: 'sel', 'aria-label': 'Preview row limit', onchange: () => refresh() },
    [5, 10, 100].map(count => h('option', { value: count, selected: count === 10 }, count + ' rows')));
  const rows = inspector({
    draft: {
      async fetch(node, signal, auto) {
        const report = await post('/api/editor/preview', {
          document: document(), node, view: 'report', limit: Number(limit.value), auto: auto || undefined,
        }, { signal }).catch(error => {
          if (!signal.aborted && node === selected) onSQL?.('-- ' + error.message);
          throw error;
        });
        if (!signal.aborted && node === selected) onSQL?.(report.step_sql || '-- No step SQL available');
        return report;
      },
    },
  });
  const title = h('b', { class: 'insp-step' });
  const controls = h('div', { class: 'ed-preview-controls', hidden: true }, title, limit,
    h('button', { class: 'btn sm', type: 'button', onclick: retry }, 'Read again'));
  const el = h('div', { class: 'ed-rows' }, controls, rows.el);

  function refresh({ delay = 0, auto = true } = {}) {
    clearTimeout(timer);
    const step = selected && nodeById(document(), selected);
    controls.hidden = !step;
    onSQL?.(step ? '-- Loading step query…' : '-- Select a step to see its query');
    if (!step) return rows.invalidate();
    title.textContent = title.title = label(step) || step.id;
    const read = () => rows.setNode(step.id, inputPorts(step).length > 0, auto);
    if (!delay) return read();
    rows.invalidate('Loading preview…');
    timer = setTimeout(read, delay);
  }

  function retry() { refresh({ auto: false }); }

  return {
    el,
    select(step) {
      const next = step?.id ?? null;
      if (selected === next) return false;
      selected = next;
      // Skip intermediate steps during keyboard navigation.
      refresh({ delay: 120 });
      return true;
    },
    edit() { if (selected) refresh({ delay: 400 }); },
    retry,
    destroy() { clearTimeout(timer); rows.destroy(); },
  };
}
