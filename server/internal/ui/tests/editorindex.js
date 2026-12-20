// The Editor's index lists pipeline files and the pipelines it cannot
// open, and shows no run state: that is on each pipeline's page. The
// editor page for a pipeline it cannot open says why, with no canvas.
import { mount as mountIndex } from '../js/pages/editorindex.js';
import { mount as mountEditor } from '../js/pages/editor.js';

const find = selector => document.querySelector(selector);
const result = find('#result');
const main = find('main');
const saved = '2026-12-19T10:04:11Z';
const listed = { pipelines: [
  { name: 'audit', path: 'pipelines/audit/audit.sql', editable: true, deployed: true, changed: false, saved },
  { name: 'draft', path: 'draft/draft.sql', editable: true, deployed: false, changed: false, saved },
  { name: 'golang', editable: false, deployed: true, changed: false,
    reason: 'Pipeline golang is built in Go. Change it in its Go code.' },
  { name: 'ingest', path: 'pipelines/ingest/ingest.sql', editable: false, deployed: true, changed: false, saved,
    reason: 'table orders has declarations the canvas cannot preserve: the editor cannot draw this SQL yet' },
  { name: 'reports', path: 'pipelines/reports/reports.sql', editable: true, deployed: true, changed: true, saved },
] };
const requests = [];
window.fetch = async (path) => {
  requests.push(path);
  switch (path.split('?')[0]) {
    case '/api/editor/pipelines': return Response.json(listed);
    case '/api/editor/catalog': return Response.json({ editable: true, kinds: [], live_pipelines: ['golang', 'ingest'] });
    case '/api/editor/document/golang':
      return Response.json({ error: listed.pipelines[2].reason }, { status: 422 });
    default: throw Error('Unexpected request ' + path);
  }
};

function assert(ok, message) {
  if (!ok) throw Error(message);
}

async function index() {
  const page = await mountIndex({ args: {}, query: new URLSearchParams(), setCrumbs() {} });
  main.replaceChildren(page.el);
  const text = main.textContent;
  assert(find('h1').textContent === 'Pipeline files', 'Title the index "Pipeline files"');
  assert(find('.ed-mark'), 'Mark the index as the editor');
  const rows = [...main.querySelectorAll('#ed-index-list tbody tr')];
  assert(rows.length === 3, 'List each file the editor can open, got ' + rows.length);
  const links = rows.map(row => row.querySelector('a').getAttribute('href'));
  assert(links.join() === '#/editor/audit,#/editor/draft,#/editor/reports', 'Link each file to its canvas: ' + links);
  assert(rows[0].textContent.includes('pipelines/audit/audit.sql'), 'Show where the SQL is');
  assert(rows[1].textContent.includes('Not deployed'), 'Say a saved file is not deployed');
  assert(rows[2].textContent.includes('Changes not deployed'), 'Say a saved change is not deployed');
  const blocked = find('#ed-index-blocked');
  assert(!blocked.closest('.card').hidden, 'Show the pipelines it cannot open');
  assert(blocked.textContent.includes('built in Go') && blocked.textContent.includes('cannot draw this SQL'), 'Give each reason');
  assert(blocked.querySelector('a[href="#/pipelines/golang"]'), 'Link a pipeline it cannot open to its page');
  // No run state: no state badge or dot, no trigger, no last update.
  assert(!main.querySelector('.badge, .dot, .state, [class*="state-"]'), 'Show no state badge or dot');
  for (const word of ['Running', 'Failed', 'Idle', 'Paused', 'Queued', 'Live', 'trigger', 'Last update', 'update #']) {
    assert(!text.includes(word), 'Show no run state, found "' + word + '"');
  }
  page.destroy?.();
}

async function cannotOpen() {
  const page = await mountEditor({ args: { pipeline: 'golang' }, query: new URLSearchParams(), setCrumbs() {} });
  main.replaceChildren(page.el);
  assert(!main.querySelector('.ed-canvas'), 'Open no canvas for a pipeline the editor cannot open');
  assert(find('[role="alert"]').textContent.includes('built in Go'), 'Say why the editor cannot open it');
  assert(main.querySelector('a[href="#/pipelines/golang"]'), 'Link to the pipeline page');
  assert(find('.ed-mark'), 'Mark the page as the editor');
  page.destroy?.();
}

try {
  await index();
  await cannotOpen();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
