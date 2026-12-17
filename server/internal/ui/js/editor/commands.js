// A short list shared by the command palette, search and input pickers.
// Only build a page of buttons even when the graph has thousands of steps.
import { h } from '../util.js';
import { kindOf, kinds, summary, outputPorts, inputPorts } from './model.js';

export function commands(host, canvas, actions) {
  const title = h('h3', { id: 'ed-command-title' });
  const input = h('input', { class: 'input', type: 'search', autocomplete: 'off',
    'aria-labelledby': title.id, 'aria-controls': 'ed-results' });
  const list = h('div', { class: 'ed-results', id: 'ed-results' });
  const dialog = h('dialog', { class: 'modal ed-commands', 'aria-labelledby': title.id },
    h('div', { class: 'ed-command-head' }, title,
      h('button', { class: 'btn sm', onclick: () => dialog.close() }, 'Close')),
    input, list);
  host.append(dialog);
  let entries = [];
  let offset = 0;

  function draw() {
    const words = input.value.trim().toLowerCase().split(/\s+/);
    const matches = entries.filter(entry => words.every(word => entry.search.includes(word)));
    list.replaceChildren();
    if (!matches.length) list.append(h('p', null, 'No matches. Try a different name or column.'));
    function page(label, delta) {
      return h('button', { onclick: () => { offset += delta; draw(); input.focus(); } }, label);
    }
    if (offset) list.append(page('Previous results', -30));
    for (const entry of matches.slice(offset, offset + 30)) {
      list.append(h('button', { onclick: () => { dialog.close(); entry.run(); } },
        h('b', null, entry.label), entry.detail && h('span', null, entry.detail)));
    }
    if (matches.length > offset + 30) list.append(page('More results', 30));
    list.scrollTop = 0;
  }
  input.addEventListener('input', () => { offset = 0; draw(); });
  dialog.addEventListener('keydown', event => {
    if (event.isComposing) return;
    const buttons = [...list.querySelectorAll('button')];
    if (event.key === 'Enter' && event.target === input) {
      event.preventDefault();
      buttons[offset ? 1 : 0]?.click();
    } else if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      const index = buttons.indexOf(event.target);
      const next = event.key === 'ArrowDown' ? index + 1 : (index === -1 ? buttons.length : index) - 1;
      (buttons[next] || input).focus();
    }
  });

  function open(mode = 'commands', port = null) {
    const { doc, selected, validation } = canvas.state;
    const current = doc.nodes.find(node => node.id === selected);
    entries = [];
    function add(label, run, detail = '', extra = '') {
      entries.push({ label, detail, run, search: [label, detail, extra].join(' ').toLowerCase() });
    }
    if (mode === 'commands') {
      for (const kind of kinds()) add('Add ' + kind.label, () => actions.add(kind), kind.group, [kind.name, kind.help].join(' '));
      if (current) {
        add('Edit step', actions.edit, 'Enter');
        for (const input of inputPorts(current)) add('Connect ' + input.label, () => open('input', input));
        add('Show rows', () => actions.preview(selected));
        add('Copy selection', canvas.copy, 'Ctrl+C');
        add('Delete selection', canvas.deleteSelected, 'Delete');
      }
      add('Paste selection', canvas.paste, 'Ctrl+V');
      add('Check changes', actions.check, 'Ctrl+Enter');
      add('Undo', canvas.undo, 'Ctrl+Z');
      add('Redo', canvas.redo, 'Ctrl+Shift+Z');
      add('Tidy', canvas.tidy);
      add('Fit', canvas.fit);
      add('Return to start', canvas.home);
      add('Save as SQL', actions.save);
    }
    if (port && doc.edges.some(edge => edge.to === selected && edge.to_port === port.name)) {
      add('Disconnect ' + port.label, () => canvas.wire(selected, port.name, ''));
    }
    const issues = new Map();
    for (const problem of validation?.problems || []) {
      issues.set(problem.node, (issues.get(problem.node) || '') + ' ' + problem.message);
    }
    doc.nodes.forEach((node, index) => {
      if (port && (!outputPorts(node).length || node.id === selected)) return;
      const columns = validation?.nodes[node.id]?.columns?.map(column => column.name) || [];
      const label = kindOf(node.kind).label + ' · ' + summary(node);
      add(label, () => {
        if (port) canvas.wire(selected, port.name, node.id, outputPorts(node)[0].name);
        else {
          canvas.focus(node.id);
          actions.reveal();
        }
      }, 'Step ' + (index + 1), [node.kind, ...Object.values(node.fields), ...columns, issues.get(node.id)].join(' '));
    });
    title.textContent = port ? 'Connect ' + port.label.toLowerCase() : mode === 'commands' ? 'Commands' : 'Find a step';
    input.placeholder = mode === 'commands' ? 'Add a step, jump or run an action' : 'Name, kind, column or error';
    input.value = '';
    offset = 0;
    draw();
    dialog.showModal();
    input.focus();
  }
  return open;
}
