// Serve server/internal/ui locally and open tests/checks.html. The pages
// run in the real shell against the hand-made fixtures. A failed update
// shows where it failed with its SQL, plan and error side by side; the
// gates an update measured show on the update, in the update lists and on
// the table's Checks tab, whose button measures them again.

const result = document.querySelector('#result');
function check(condition, message) {
  if (!condition) throw Error(message);
}

function until(ready, what) {
  if (ready()) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const observer = new MutationObserver(() => {
      if (!ready()) return;
      observer.disconnect();
      clearTimeout(timer);
      resolve();
    });
    const timer = setTimeout(() => {
      observer.disconnect();
      reject(Error('Timed out waiting for ' + what));
    }, 5000);
    observer.observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true });
  });
}

const cardNamed = (content, title) => [...content.querySelectorAll('.card')].find(card => card.querySelector('.card-head h2')?.textContent === title);

async function run() {
  history.replaceState(null, '', '#/pipelines/billing/updates/12');
  const html = await fetch('../index.html').then(response => response.text());
  const shell = new DOMParser().parseFromString(html, 'text/html');
  document.body.append(shell.querySelector('#menu'), shell.querySelector('.app'));
  const read = window.fetch;
  const posts = [];
  window.EventSource = class extends EventTarget { close() {} };
  let caller = null; // null: the fixture's info, which names no role
  window.fetch = async (url, options) => {
    const path = url.split('?')[0];
    if (path === '/api/info' && caller) {
      const info = await read('../fixtures/api/info.json').then(response => response.json());
      return new Response(JSON.stringify({ ...info, auth: true, caller }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }
    if (options?.method === 'POST') {
      posts.push(url);
      check(path === '/api/pipelines/ingest/checks/run', 'Unexpected write ' + url);
      return new Response(JSON.stringify({ pipeline: 'ingest', source: 'rerun', time: '2026-12-07T15:42:00Z',
        summary: { passed: 3, warn: 0, error: 0, critical: 0, unmeasured: 0 }, tables: [] }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }
    if (!path.startsWith('/api/')) return read(url, options);
    return read('../fixtures/api/' + path.slice(5).replace(/\/$/, '') + '.json');
  };
  await import('../js/app.js');
  const content = document.querySelector('#content');

  // The failed update: where, then SQL, plan and error side by side.
  await until(() => cardNamed(content, 'Where it failed'), 'the failure card');
  const failure = cardNamed(content, 'Where it failed');
  const where = failure.querySelector('.failure-where').textContent;
  check(where.includes('invoices') && where.includes('expect positive_amount') && where.includes('epoch 12'), 'The failure does not say where: ' + where);
  const parts = [...failure.querySelectorAll('.failure-part')];
  check(parts.length === 3, `${parts.length} failure parts, want SQL, plan and error`);
  check(parts.map(part => part.querySelector('h3').textContent).join('|') === 'SQL as it ran|Plan|Error', 'Failure parts are out of order');
  check(parts[0].textContent.includes('CONSTRAINT positive_amount EXPECT'), 'The SQL is not shown');
  check(parts[1].textContent.includes('Expect positive_amount') && parts[1].textContent.includes('failed here'), 'The plan does not mark the failed operator');
  check(parts[2].querySelector('.error-box') && parts[2].textContent.includes('INV-20991'), 'The error is not shown');
  const tops = parts.map(part => Math.round(part.getBoundingClientRect().top));
  check(new Set(tops).size === 1, 'The failure parts are not side by side on a wide screen: ' + tops);
  check(!content.querySelector('.stack > .error-box, .page-head + .stack .error-box'), 'The error shows twice');
  const gates = cardNamed(content, 'Checks');
  check(gates && gates.querySelectorAll('tbody tr').length === 2, 'The update does not list its two gates');
  check(gates.querySelector('[data-result="warn"]') && gates.querySelector('[data-result="passed"]'), 'The gate results are not shown');
  check([...content.querySelectorAll('.kpi .k')].some(label => label.textContent === 'Checks'), 'No Checks figure on the update');

  // A narrow screen stacks the parts.
  failure.style.width = '420px';
  await new Promise(resolve => requestAnimationFrame(resolve));
  const stacked = [...failure.querySelectorAll('.failure-part')].map(part => Math.round(part.getBoundingClientRect().top));
  check(new Set(stacked).size === 3, 'The failure parts do not stack in a narrow card');
  failure.style.width = '';

  // The update lists: a Checks column with the worst level.
  location.hash = '#/pipelines/ingest/updates';
  await until(() => [...content.querySelectorAll('th')].some(head => head.textContent === 'Checks'), 'the Checks column on the pipeline page');
  check(content.querySelector('td .checks-badge[data-result="warn"]'), 'The pipeline page shows no warn badge for update 23');
  location.hash = '#/updates';
  await until(() => [...content.querySelectorAll('th')].some(head => head.textContent === 'Checks'), 'the Checks column on the Updates page');
  check(content.querySelector('td .checks-badge'), 'The Updates page shows no checks badge');

  // The table's Checks tab, and a checks-only run.
  location.hash = '#/pipelines/ingest/tables/events_clean?tab=checks';
  await until(() => cardNamed(content, 'Check runs'), 'the Checks tab');
  const latest = cardNamed(content, 'Gates as last measured');
  check(latest.querySelectorAll('tbody tr').length === 3, 'The latest gates are not listed');
  check(latest.querySelector('.card-head').textContent.includes('checks-only run'), 'The latest run does not say it was a checks-only run');
  const runs = cardNamed(content, 'Check runs');
  check(runs.querySelectorAll('tbody tr').length === 3, 'The check runs are not listed');
  check([...runs.querySelectorAll('th')].map(head => head.textContent).includes('seq_outliers'), 'The runs have no column per gate');
  const button = latest.querySelector('[data-focus="run-checks"]');
  check(button && button.textContent === 'Run checks now', 'No Run checks button');
  button.click();
  await until(() => posts.length === 1 && !document.querySelector('[data-focus="run-checks"][disabled]'), 'the checks run');
  check(posts[0] === '/api/pipelines/ingest/checks/run?table=events_clean', 'The run asked for ' + posts[0]);
  check([...document.querySelectorAll('.toast')].some(toast => toast.textContent.includes('checks passed')), 'No toast says the checks passed');

  // A viewer sees the button off, with the role it needs.
  const api = await import('../js/api.js');
  caller = { name: 'vera', role: 'viewer', pipelines: [] };
  api.invalidate('/api/');
  await api.info();
  location.hash = '#/pipelines/ingest/tables/events_clean?tab=checks&as=viewer';
  await until(() => document.querySelector('[data-focus="run-checks"][data-needs-role="operator"]'), 'the run button off for a viewer');
  const off = document.querySelector('[data-focus="run-checks"]');
  check(off.disabled && off.title.includes('Needs the operator role on ingest.'), 'The run button is not off for a viewer: ' + off.title);
  off.click();
  check(posts.length === 1, 'A viewer could start a checks run');
}

try {
  await run();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
