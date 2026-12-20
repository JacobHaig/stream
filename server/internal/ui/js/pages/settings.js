// The Settings tab of the pipeline page (#/pipelines/NAME/settings): when a
// pipeline runs, on what compute, with which parameters, and the defaults
// its tables and file sources take.
//
// The page edits the pipeline's saved settings: overrides on top of
// stream.yaml, kept by the server until they are reset. Nothing is saved
// until the reader reviews what the change does (a dry run), and a change
// that would rebuild a table says so first. Every change sends the version
// of the settings the page read; the server refuses it (412) when someone
// else changed them first. A change to a busy pipeline waits for its next
// idle point, and the page shows it as pending. The History section lists
// every saved version with who saved it and why, shows what each changed,
// and rolls back to one.
//
// stream.yaml stays the source of truth. When the saved settings differ
// from it (for the server's target), the page lists the drift and shows
// the stream.yaml keys to commit. A target with saved_settings: refuse
// takes no saved settings: the page says so and offers no save.

import { h, fill, fmtAgo, fmtTime, triggerText } from '../util.js';
import * as api from '../api.js';
import { card, table, toast, confirmDialog, field, emptyState, categoryChip } from '../components.js';

const SOURCE_TEXT = {
  default: 'default', 'stream.yaml': 'stream.yaml', compute: 'compute pool', saved: 'saved', code: 'Go code', unsaved: 'not saved',
};

const TRIGGER_HELP = {
  every: 'Look at the sources at a fixed interval and run when one has new input. Upstream commits also wake the pipeline.',
  on_arrival: 'Look at the sources a few times a second (a cheap change check) and start once new files stop changing for the settle window.',
  cron: 'Look at the sources at the times of a cron expression and run when one has new input.',
  continuous: 'Run updates back to back; when nothing is new, wait a moment and look again.',
  manual: 'Run only when asked (Run now, the API), or when an upstream pipeline commits a table this one reads.',
};

const TRIGGER_DEFAULTS = { every: { every: '30s' }, on_arrival: {}, cron: { cron: '@hourly' }, continuous: {}, manual: {} };

// What a value of each parameter type looks like, for the input's
// placeholder.
const TYPE_EXAMPLE = {
  string: 'any text', int: '42', decimal: '10.50', double: '0.25', date: '2026-12-31',
  timestamp: '2026-12-31 23:59:00', bool: 'true or false', identifier: 'schema.table',
};

const RESERVED = new Set(['ALL', 'AND', 'AS', 'BETWEEN', 'BY', 'CASE', 'CAST', 'CREATE', 'CROSS', 'DISTINCT', 'ELSE', 'END', 'EXCEPT',
  'FALSE', 'FROM', 'FULL', 'GROUP', 'HAVING', 'ILIKE', 'IN', 'INNER', 'INTERSECT', 'IS', 'JOIN', 'LEFT', 'LIKE', 'LIMIT', 'NATURAL',
  'NOT', 'NULL', 'ON', 'OR', 'ORDER', 'OUTER', 'RIGHT', 'SELECT', 'THEN', 'TRUE', 'UNION', 'USING', 'WHEN', 'WHERE', 'WITH']);

const SECRET_REFERENCE = /^\s*\{\{\s*secret:\s*[A-Za-z_][A-Za-z0-9_]*\s*\}\}\s*$/;

// checkValue says why a value does not fit a parameter's type, or returns
// ''. The server checks again; this only says it sooner.
export function checkValue(type, value) {
  const text = String(value ?? '');
  if (/[\r\n\0]/.test(text)) return 'A value cannot hold a line break.';
  if (SECRET_REFERENCE.test(text)) return type === 'string' || !type ? '' : 'Only a string parameter can refer to a secret.';
  const trimmed = text.trim();
  switch (type) {
    case 'int': {
      if (!/^[+-]?\d+$/.test(trimmed)) return 'Want a whole number, such as 42 or -7.';
      const number = BigInt(trimmed.replace(/^\+/, ''));
      return number > 9223372036854775807n || number < -9223372036854775808n ? 'The number does not fit in 64 bits.' : '';
    }
    case 'decimal':
      if (!/^[+-]?(\d+(\.\d*)?|\.\d+)$/.test(trimmed)) return 'Want a number such as 10.50 or -3, with no exponent.';
      return trimmed.replace(/[^0-9]/g, '').replace(/^0+/, '').length > 38 ? 'A decimal has at most 38 digits.' : '';
    case 'double':
      return /^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$/.test(trimmed) && Number.isFinite(Number(trimmed)) ? '' : 'Want a number such as 0.25 or 1e-3.';
    case 'date': {
      const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(trimmed);
      if (!match) return 'Want a date as YYYY-MM-DD, such as 2026-12-31.';
      const day = new Date(Date.UTC(+match[1], +match[2] - 1, +match[3]));
      return day.getUTCMonth() === +match[2] - 1 && day.getUTCDate() === +match[3] ? '' : 'That day is not in the calendar.';
    }
    case 'timestamp':
      return /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})?)?$/.test(trimmed) ? '' : 'Want a timestamp such as 2026-12-31 23:59:00 or 2026-12-31T23:59:00Z.';
    case 'bool':
      return /^(true|false)$/i.test(trimmed) ? '' : 'Want true or false.';
    case 'identifier':
      if (!/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/.test(trimmed)) return 'Want a name such as orders or sales.orders: letters, digits and _, joined by dots.';
      return trimmed.split('.').some((part) => RESERVED.has(part.toUpperCase())) ? 'A reserved word of the SQL cannot be a name.' : '';
    default:
      return '';
  }
}

const clone = (value) => (value == null ? value : JSON.parse(JSON.stringify(value)));
const same = (a, b) => JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

// Remove empty objects so that the draft compares equal to what the server
// saved.
function tidy(overrides) {
  const out = clone(overrides) || {};
  if (out.ingestion && !Object.keys(out.ingestion).length) delete out.ingestion;
  if (out.parameters && !Object.keys(out.parameters).length) delete out.parameters;
  return out;
}

export async function mount(ctx) {
  const name = ctx.args.pipeline;
  const el = h('div', { class: 'detail-page settings-page' });
  let view = null;
  // patch is the promotion patch while the saved settings drift.
  let patch = null;
  let draft = {};
  let adding = { name: '', value: '' };
  // stale is set when the server refused a change because the settings
  // changed since the page read them.
  let stale = false;
  // history is the History section, made once per load: a paint for an
  // edit of the draft keeps it as it is.
  let history = null;
  // identities are the service identities of /api/identities, for the
  // Runs as card.
  let identities = [];

  // base is what the draft starts from: a change that waits for the
  // pipeline to be idle, else the saved settings.
  const base = () => (view.pending ? view.pending.overrides : view.saved) || {};

  async function load() {
    [view, identities] = await Promise.all([api.settings(name), api.identities().catch(() => [])]);
    patch = (view.drift || []).length ? await api.settingsPatch(name).catch(() => null) : null;
    draft = tidy(base());
    stale = false;
    history = historySection(name, {
      current: () => view,
      readOnly: api.INFO.read_only || refuses(),
      locked: api.can('editor', name) ? '' : api.whyNot('editor', name),
      onRefused: refused,
      onChange: () => load().catch((error) => toast(error.message, true)),
    });
    paint();
  }

  // refused reports a change the server did not make. It returns true when
  // the reason is that the settings changed since the page read them.
  function refused(error) {
    if (error.status !== 412) return false;
    stale = true;
    paint();
    toast('The settings changed since this page read them. Load them again, then make the change.', true);
    return true;
  }
  // savedText says what a change that was saved does next.
  function savedText(result, verb) {
    if (result.pending) return `${name}: ${verb}; the pipeline is busy, so the change applies at its next idle point`;
    return result.update_id ? `${name}: ${verb}; update #${result.update_id} applies it` : `${name}: ${verb}`;
  }

  // refuses says that the target takes settings from stream.yaml only.
  const refuses = () => view.saved_settings === 'refuse';
  // allowed says that the pipeline takes a setting at all (a Go pipeline
  // takes only the trigger and compute); editable that the page may change
  // it now.
  const allowed = (key) => (view.editable || []).includes(key.split('.')[0]);
  const editable = (key) => !refuses() && allowed(key);
  const targetText = () => (view.target ? `stream.yaml (target ${view.target})` : 'stream.yaml');

  // The value stream.yaml (or the code) gives a field, and the one in effect
  // with the draft applied.
  function fileValue(key) {
    const [head, tail] = key.split('.');
    return tail ? view.file[head]?.[tail] : view.file[head];
  }
  function draftValue(key) {
    const [head, tail] = key.split('.');
    return tail ? draft[head]?.[tail] : draft[head];
  }
  function shown(key) {
    const value = draftValue(key);
    if (value !== undefined) return value;
    // An effective value the file does not set (a pool's parallelism)
    // shows as what is in effect today.
    const [head, tail] = key.split('.');
    return tail ? view.effective[head]?.[tail] : view.effective[head];
  }
  function savedValue(key) {
    const [head, tail] = key.split('.');
    return tail ? base()[head]?.[tail] : base()[head];
  }
  // set writes one field of the draft. The file's own value removes the
  // override, so the field goes back to following stream.yaml.
  function set(key, value) {
    const [head, tail] = key.split('.');
    const unset = value === undefined || same(value, fileValue(key));
    if (tail) {
      draft[head] = draft[head] || {};
      if (unset) delete draft[head][tail]; else draft[head][tail] = value;
    } else if (unset) delete draft[head];
    else draft[head] = value;
    draft = tidy(draft);
    paint();
  }
  function sourceOf(key) {
    const value = draftValue(key);
    if (!same(value, savedValue(key))) return 'unsaved';
    if (value !== undefined) return 'saved';
    return view.sources[key] || 'default';
  }
  function sourceTag(key) {
    const source = sourceOf(key);
    return h('span', { class: ['source-tag', 'source-' + source.replace('.', '-')], title: 'Where this value comes from' }, SOURCE_TEXT[source] || source);
  }
  function resetLink(key) {
    if (draftValue(key) === undefined) return null;
    return h('button', { class: 'btn ghost sm', type: 'button', onclick: () => set(key, undefined) }, 'Use stream.yaml');
  }
  function row(label, key, control, help) {
    return h('div', { class: 'setting-row' },
      field(label, control, { help }),
      h('div', { class: 'setting-meta' }, sourceTag(key), resetLink(key)));
  }
  function select(key, options, { labels = {}, allowEmpty = null } = {}) {
    const current = shown(key) ?? '';
    const choices = allowEmpty != null ? ['', ...options] : options;
    return h('select', { class: 'sel', disabled: !editable(key) || null, onchange: (event) => set(key, event.target.value === '' ? undefined : event.target.value) },
      choices.map((option) => h('option', { value: option, selected: option === current || null }, option === '' ? allowEmpty : labels[option] || option)));
  }
  function text(key, { placeholder = '', numeric = false } = {}) {
    const current = shown(key);
    return h('input', { class: 'input', value: current ?? '', placeholder, inputmode: numeric ? 'numeric' : null, disabled: !editable(key) || null,
      onchange: (event) => {
        const raw = event.target.value.trim();
        if (raw === '') return set(key, undefined);
        if (numeric) {
          const number = Number(raw);
          if (!Number.isInteger(number) || number < 0) { toast('Enter a whole number of 0 or more', true); event.target.value = current ?? ''; return; }
          return set(key, number);
        }
        set(key, raw);
      } });
  }

  // ---- trigger ----
  function triggerCard() {
    const trigger = shown('trigger') || { kind: 'manual' };
    const update = (patch) => set('trigger', { ...trigger, ...patch });
    const input = (fieldName, placeholder) => h('input', { class: 'input', value: trigger[fieldName] || '', placeholder, disabled: !editable('trigger') || null,
      onchange: (event) => update({ [fieldName]: event.target.value.trim() || undefined }) });
    const kind = h('select', { class: 'sel', disabled: !editable('trigger') || null, onchange: (event) => set('trigger', { kind: event.target.value, ...TRIGGER_DEFAULTS[event.target.value] }) },
      (view.choices.trigger || []).map((option) => h('option', { value: option, selected: option === trigger.kind || null }, triggerLabel(option))));
    const details = [];
    if (trigger.kind === 'every') details.push(field('Check every', input('every', '30s'), { help: 'A duration: 500ms, 30s, 5m, 2h, 1d.' }));
    if (trigger.kind === 'on_arrival') {
      details.push(field('Look for new files every', input('every', '250ms'), { help: 'Blank: 250ms. Each look asks the folder for a change token, not a full listing.' }));
      details.push(field('Settle window', input('settle', '1s'), { help: 'Blank: 1s. New input must stop changing this long before an update starts.' }));
    }
    if (trigger.kind === 'cron') {
      details.push(field('Cron expression', input('cron', '0 * * * *'), { help: '5 fields (minute hour day month weekday) or @hourly, @daily, @weekly, @monthly.' }));
      details.push(field('Time zone', input('timezone', 'server local time'), { help: 'An IANA zone such as Europe/Paris. Blank: the server\'s zone.' }));
    }
    return card('Trigger', h('div', { class: 'stack' },
      row('When the pipeline runs', 'trigger', kind, TRIGGER_HELP[trigger.kind]),
      details.length ? h('div', { class: 'grid g2' }, details) : null,
      h('div', { class: 'sub muted' }, 'In effect now: ', triggerText(view.effective.trigger))),
    { hint: 'applies at once, no update needed' });
  }

  // ---- compute ----
  function computeCard() {
    const pools = view.pools || [];
    const pool = select('compute', pools.map((option) => option.name), {
      labels: Object.fromEntries(pools.map((option) => [option.name, poolLabel(option)])) });
    const poolCols = [
      { label: 'Pool', render: (option) => h('div', null, h('div', { class: 'name' }, option.name), option.description ? h('div', { class: 'sub' }, option.description) : null) },
      { label: 'Parallelism', num: true, render: (option) => option.parallelism || h('span', { class: 'muted' }, 'engine default') },
      { label: 'Memory per source', num: true, render: (option) => option.memory_bound || h('span', { class: 'muted' }, 'automatic') },
      { label: 'Updates at once', num: true, render: (option) => `${option.running} running / ${option.max_concurrent_updates || 'no limit'}` },
      { label: 'Pipelines', render: (option) => option.pipelines.length ? option.pipelines.join(', ') : h('span', { class: 'muted' }, 'none') },
    ];
    return card('Compute', h('div', { class: 'stack' },
      h('div', { class: 'grid g2' },
        row('Compute pool', 'compute', pool, 'A pool sets the default parallelism and memory of its pipelines, and how many of their updates run at once.'),
        allowed('parallelism') ? row('Parallelism', 'parallelism', text('parallelism', { placeholder: 'from the pool', numeric: true }), 'Operators run at once in each update. Blank or 0: the pool\'s value, else the engine default (one per CPU).') : null),
      table(poolCols, pools, { records: true, compact: true, empty: 'No pools.' }),
      h('div', { class: 'sub muted' }, 'Pools are declared under compute: in stream.yaml. Every pool runs in this server\'s engine today; a pool is where a remote cluster will attach when distributed execution lands.')),
    { hint: 'pool changes apply to the next update' });
  }

  // ---- parameters ----
  function parametersCard() {
    if (!allowed('parameters')) return null;
    const parameters = view.parameters.map((item) => item.name);
    for (const extra of Object.keys(draft.parameters || {})) if (!parameters.includes(extra)) parameters.push(extra);
    parameters.sort();
    const fileParams = view.file.parameters || {};
    const draftParams = draft.parameters || {};
    const savedParams = base().parameters || {};
    const info = Object.fromEntries(view.parameters.map((item) => [item.name, item]));
    const setParam = (key, value) => {
      const next = { ...draftParams };
      if (value === undefined || (key in fileParams && value === fileParams[key])) delete next[key]; else next[key] = value;
      draft.parameters = next;
      draft = tidy(draft);
      paint();
    };
    const rows = parameters.map((key) => ({ key, item: info[key] }));
    const typeOf = (key) => (info[key] && info[key].type) || 'string';
    const valueInput = (key) => {
      const item = info[key];
      const current = draftParams[key] ?? fileParams[key] ?? '';
      const problem = key in draftParams ? checkValue(typeOf(key), draftParams[key]) : '';
      const missing = view.missing.includes(key) && !(key in draftParams);
      const message = h('div', { class: 'sub field-error', id: 'param-error-' + key, role: problem ? 'alert' : null }, problem);
      const input = h('input', { class: ['input', 'mono', (missing || problem) && 'invalid'], value: current,
        placeholder: key in fileParams ? '' : TYPE_EXAMPLE[typeOf(key)] || 'no value',
        inputmode: ['int', 'decimal', 'double'].includes(typeOf(key)) ? 'decimal' : null,
        'aria-label': `Value of ${key} (${typeOf(key)})`, 'aria-invalid': problem ? 'true' : null,
        'aria-describedby': 'param-error-' + key, disabled: refuses() || null, onchange: (event) => setParam(key, event.target.value) });
      return h('div', null, input, item && item.secret ? h('div', { class: 'sub muted' }, `the value of the secret ${item.secret}; it never shows here`) : null, message);
    };
    const cols = [
      { label: 'Name', render: ({ key, item }) => h('div', null, h('div', { class: 'name mono' }, `{{${key}}}`),
        item && !item.referenced ? h('div', { class: 'sub muted' }, 'not used by the SQL') : null) },
      { label: 'Type', render: ({ key }) => h('span', { class: 'mono' }, typeOf(key)) },
      { label: 'Value', wide: true, render: ({ key }) => valueInput(key) },
      { label: 'stream.yaml', render: ({ key }) => key in fileParams ? h('span', { class: 'mono' }, fileParams[key] || '""') : h('span', { class: 'muted' }, 'not set') },
      { label: 'Source', render: ({ key }) => {
        const source = !same(draftParams[key], savedParams[key]) ? 'unsaved' : key in draftParams ? 'saved' : key in fileParams ? 'stream.yaml' : 'default';
        return h('span', { class: ['source-tag', 'source-' + source.replace('.', '-')] }, SOURCE_TEXT[source]);
      } },
      { label: '', render: ({ key }) => key in draftParams ? h('button', { class: 'btn ghost sm', type: 'button', onclick: () => setParam(key, undefined) },
        key in fileParams ? 'Use stream.yaml' : 'Remove') : null },
    ];
    const newName = h('input', { class: 'input mono', placeholder: 'name', value: adding.name, 'aria-label': 'New parameter name', oninput: (event) => { adding.name = event.target.value; } });
    const newValue = h('input', { class: 'input mono', placeholder: 'value', value: adding.value, 'aria-label': 'New parameter value', oninput: (event) => { adding.value = event.target.value; } });
    const add = h('button', { class: 'btn', type: 'button', onclick: () => {
      const key = adding.name.trim();
      if (!/^[A-Za-z_][A-Za-z0-9_.-]*$/.test(key) || key.startsWith('pipeline.')) { toast('A name starts with a letter or _ and holds letters, digits, _, - and .', true); return; }
      adding = { name: '', value: '' };
      setParam(key, newValue.value);
    } }, 'Add parameter');
    return card('Parameters', h('div', { class: 'stack' },
      view.missing.length ? h('div', { class: 'warn-box' }, h('b', null, 'Missing values. '),
        `The SQL refers to ${view.missing.map((key) => '{{' + key + '}}').join(', ')} with no value, so the pipeline cannot be built until each has one.`) : null,
      rows.length ? table(cols, rows, { records: true }) : emptyState('No parameters', 'Write {{name}} in the SQL, then give it a value here or under parameters: in stream.yaml.'),
      refuses() ? null : h('div', { class: 'row param-add' }, newName, newValue, add),
      h('div', { class: 'sub muted' }, 'Each value goes into the SQL as one literal of its type, declared in stream.yaml (string when none): WHERE region = {{region}} compares with the string \'eu\'. Inside a quoted string the value is part of the string. A secret is written {{secret:name}} and its value never shows. {{pipeline.name}} is always the pipeline\'s name. A changed value is a changed definition: tables follow their refresh policy.')),
    { hint: 'changes run one update' });
  }

  // ---- file sources and tables ----
  function readingCard() {
    if (!allowed('ingestion')) return null;
    const choices = view.choices;
    return card('Reading files', h('div', { class: 'grid g2' },
      row('Schema evolution', 'schema_evolution', select('schema_evolution', choices.schema_evolution), 'What a new column in the files does, for read_files calls that do not say.'),
      row('Mode', 'ingestion.mode', select('ingestion.mode', choices['ingestion.mode'], { allowEmpty: 'source default (strict)' }), 'Permissive skips input it cannot read instead of failing.'),
      row('Skip', 'ingestion.skip_mode', select('ingestion.skip_mode', choices['ingestion.skip'], { allowEmpty: 'source default (record)' }), 'In permissive mode: a bad record, its segment, or the whole file.'),
      row('Retries per piece', 'ingestion.chunk_retries', text('ingestion.chunk_retries', { placeholder: 'source default (2)', numeric: true }), '0 turns retries off.'),
      row('Schema policy', 'ingestion.schema_policy', select('ingestion.schema_policy', choices['ingestion.schema'], { allowEmpty: 'source default (evolve)' }), 'Whether the inferred schema may change after the first read.'),
      row('Memory bound per source', 'ingestion.memory_bound', text('ingestion.memory_bound', { placeholder: 'automatic' }), 'A size such as 64MiB. Blank: the pool\'s, else automatic.')),
    { hint: 'defaults for read_files; SQL options win' });
  }
  // ---- run as ----
  // identityCard shows the identity the pipeline runs as: it decides which
  // secrets and storage locations the pipeline's SQL may use. Only an
  // admin changes it; the change goes through Review and save.
  function identityCard() {
    if (!allowed('run_as')) return null;
    const fromFile = fileValue('run_as') || 'default';
    const current = shown('run_as') || fromFile;
    const names = identities.map((identity) => identity.name);
    if (!names.includes(current)) names.push(current);
    const admin = api.can('admin', name);
    const control = h('select', { class: 'sel', id: 'settings-run-as', disabled: !editable('run_as') || !admin || null,
      title: admin ? null : api.whyNot('admin', name), 'data-needs-role': admin ? null : 'admin',
      onchange: (event) => set('run_as', event.target.value === fromFile ? undefined : event.target.value) },
    names.map((option) => h('option', { value: option, selected: option === current || null }, option)));
    const identity = identities.find((each) => each.name === current);
    const list = (items, none) => (items.length ? h('span', { class: 'mono' }, items.join(', ')) : h('span', { class: 'muted' }, none));
    const allows = !identity ? h('div', { class: 'sub muted' }, 'This identity is not in the list of identities.')
      : identity.open ? h('div', { class: 'sub', id: 'settings-run-as-allows' }, 'It may read every secret and every storage location: stream.yaml declares no identities.')
        : h('div', { class: 'sub', id: 'settings-run-as-allows' },
          h('div', null, 'Secrets: ', list(identity.secrets, 'none')),
          h('div', null, 'Storage: ', list(identity.storage, 'only the project\'s own')));
    return card('Runs as', h('div', { class: 'stack' },
      row('Identity', 'run_as', control, 'The service identity the pipeline runs as, whoever starts the update. It decides which secrets and storage locations the SQL may use. Only an admin changes it.'),
      allows),
    { hint: 'applies to the next update' });
  }
  function tablesCard() {
    if (!allowed('refresh_policy')) return null;
    const lineage = draftValue('lineage_capture') ?? view.effective.lineage_capture;
    const lineageSelect = h('select', { class: 'sel', disabled: !editable('lineage_capture') || null, onchange: (event) => set('lineage_capture', event.target.value === '' ? undefined : event.target.value === 'true') },
      [['', 'engine default'], ['true', 'record files read'], ['false', 'do not record']].map(([value, label]) =>
        h('option', { value, selected: String(lineage ?? '') === value || null }, label)));
    return card('Tables', h('div', { class: 'grid g2' },
      row('Refresh policy', 'refresh_policy', select('refresh_policy', view.choices.refresh_policy), 'What a changed definition does to rows already in a table: compute them again, or apply only to new data.'),
      row('Failed expectations', 'on_violation', select('on_violation', view.choices.on_violation), 'For expectations with no ON VIOLATION: keep and count, drop the row, or fail the update.'),
      row('File lineage', 'lineage_capture', lineageSelect, 'Record which files each epoch read, for stream lineage TABLE --version N.')),
    { hint: 'defaults for tables that set none' });
  }

  // ---- drift and promotion ----
  function driftCard() {
    const drift = view.drift || [];
    if (!drift.length) return null;
    const cols = [
      { label: 'Setting', render: (item) => h('span', { class: 'mono' }, item.setting) },
      { label: 'stream.yaml', render: (item) => item.file ? h('span', { class: 'mono' }, item.file) : h('span', { class: 'muted' }, 'default') },
      { label: 'Saved', render: (item) => h('span', { class: 'mono' }, item.saved) },
    ];
    const code = patch && patch.yaml ? h('pre', { class: 'code patch-yaml', tabindex: '0', 'aria-label': 'stream.yaml keys to commit' }, patch.yaml) : null;
    const copy = code ? h('button', { class: 'btn sm', type: 'button', onclick: async () => {
      try {
        await navigator.clipboard.writeText(patch.yaml);
        toast('Copied the stream.yaml keys');
      } catch {
        toast('Select the keys and copy them: the browser did not allow the copy', true);
      }
    } }, 'Copy the keys') : null;
    const applied = !(view.ignored && refuses());
    return card('Drift from stream.yaml', h('div', { class: 'stack drift-card' },
      h('div', null, applied
        ? `The saved settings change ${drift.length === 1 ? '1 setting' : drift.length + ' settings'} of ${targetText()}. stream.yaml is the source of truth: commit these keys to it, deploy, then reset the saved settings.`
        : `A saved settings file changes ${drift.length === 1 ? '1 setting' : drift.length + ' settings'} of ${targetText()}, but it does not apply here. Commit these keys if you want them, then delete the file.`),
      table(cols, drift, { records: true, compact: true }),
      code ? h('div', { class: 'row patch-head' }, h('span', { class: 'sub' }, 'The keys for ' + (patch.path || []).join(' › ')), copy) : null,
      code),
    { hint: 'promote to the file' });
  }

  // ---- saving ----
  async function review() {
    let result;
    try {
      result = await api.saveSettings(name, draft, { dryRun: true, version: view.version });
    } catch (error) {
      if (!refused(error)) toast(error.message, true);
      return;
    }
    const decision = await changeDialog('Save settings', result, { okLabel: 'Save' });
    if (!decision) return;
    try {
      const saved = await api.saveSettings(name, draft, { fullRefresh: decision.fullRefresh, reason: decision.reason, version: view.version });
      toast(savedText(saved, 'saved'));
      api.invalidate('/api/');
      await load();
    } catch (error) {
      if (!refused(error)) toast(error.message, true);
    }
  }
  async function resetAll() {
    const question = view.ignored
      ? ['Delete the saved settings file?', `${name} already runs with ${targetText()}: the file does not apply here. Commit what you want to keep first.`, 'Delete']
      : ['Reset every setting?', `${name} goes back to ${targetText()}. Changes that touch the definition run one update.`, 'Reset'];
    if (!(await confirmDialog(...question))) return;
    try {
      const result = await api.resetSettings(name, { version: view.version });
      toast(savedText(result, 'reset'));
      api.invalidate('/api/');
      await load();
    } catch (error) {
      if (!refused(error)) toast(error.message, true);
    }
  }

  function paint() {
    const dirty = !same(tidy(draft), tidy(base()));
    // A caller whose role cannot change settings reads them as on a
    // read-only server, with a note that says which role it needs.
    const readOnly = api.INFO.read_only || !api.can('editor', name);
    const mayRun = api.can('operator', name);
    const head = h('div', { class: 'page-head' },
      h('div', null,
        h('h2', null, 'Settings'),
        h('div', { class: 'sub' },
          h('span', null, refuses() ? `Only ${targetText()} counts here: saved settings are refused.`
            : (view.editable || []).length > 2 ? `Saved settings win over ${targetText()} until they are reset.` : 'A Go pipeline: its code fixes everything but when and where it runs.'),
          view.updated_at ? h('span', { title: fmtTime(view.updated_at, true) }, 'last saved ' + fmtAgo(view.updated_at)) : h('span', null, 'nothing saved'),
          view.settings_hash ? h('span', { class: 'mono', title: 'Content hash of the settings the next update records: ' + view.settings_hash }, 'settings ' + view.settings_hash.slice(0, 12)) : null)),
      h('div', { class: 'actions' },
        api.INFO.read_only ? null : h('button', { class: 'btn', type: 'button', ...(mayRun ? {} : { disabled: true, title: api.whyNot('operator', name), 'data-needs-role': 'operator' }),
          onclick: () => runWithDialog(name, view, () => load()) }, 'Run with…'),
        readOnly || !(view.updated_at || view.pending || view.ignored) ? null : h('button', { class: 'btn danger', type: 'button', onclick: resetAll },
          view.ignored ? 'Delete the saved file' : 'Reset all')));
    const banners = [];
    if (readOnly && !api.INFO.read_only) banners.push(h('div', { class: 'note-box info', id: 'settings-role-note' }, h('b', null, 'You can read these settings, but not change them. '),
      api.whyNot('editor', name)));
    if (refuses()) banners.push(h('div', { class: 'note-box info refuse-note', role: 'note' }, h('b', null, 'Settings come from stream.yaml only. '),
      `${view.target ? 'Target ' + view.target : 'This project'} sets saved_settings: refuse, so the server does not save settings here. Change stream.yaml and restart the server. To try values once, use Run with…`));
    if (stale) banners.push(h('div', { class: 'error-box' }, h('b', null, 'The settings changed since this page read them. '),
      h('span', null, 'Someone else saved a change, so yours was not saved. Load the new settings (your changes on this page are lost), then make the change again. '),
      h('button', { class: 'btn sm', type: 'button', onclick: () => load().catch((error) => toast(error.message, true)) }, 'Load the new settings')));
    if (view.pending) banners.push(h('div', { class: 'note-box info' }, h('b', null, 'A change waits for the pipeline to be idle. '),
      `It was saved ${fmtAgo(view.pending.since)} and applies when the running update ends${view.pending.full_refresh ? ', with a full refresh' : ''}. Until then the settings in effect are the ones before it.`));
    if (view.refresh_pending) banners.push(h('div', { class: 'warn-box' }, h('b', null, 'A full refresh is pending. '),
      'A saved change needs a full refresh that has not completed yet. It runs at the next update, also after a restart.'));
    if (view.run_override) banners.push(h('div', { class: 'warn-box' }, h('b', null, 'A run with its own settings is installed. '),
      `Update #${view.run_override.update_id} runs with ${view.run_override.reason.replace(/^run with /, '')}. These settings come back when it ends.`));
    const footer = readOnly || refuses() ? null : h('div', { class: ['settings-footer', dirty && 'dirty'] },
      h('span', { class: 'sub' }, dirty ? 'You have changes that are not saved.' : 'No changes.'),
      h('div', { class: 'row' },
        h('button', { class: 'btn', type: 'button', disabled: !dirty || null, onclick: () => { draft = tidy(base()); paint(); } }, 'Discard'),
        h('button', { class: 'btn primary', type: 'button', disabled: !dirty || stale || null, onclick: review }, 'Review and save')));
    fill(el, head, banners,
      h('div', { class: 'stack' }, driftCard(), triggerCard(), computeCard(), identityCard(), parametersCard(), readingCard(), tablesCard(), history),
      footer);
  }

  await load();
  return { el };
}

const triggerLabel = (kind) => ({ every: 'Every interval', on_arrival: 'When files arrive', cron: 'On a cron schedule', continuous: 'Continuously', manual: 'Manually' }[kind] || kind);

function poolLabel(pool) {
  const parts = [];
  if (pool.parallelism) parts.push(`parallelism ${pool.parallelism}`);
  if (pool.max_concurrent_updates) parts.push(`${pool.max_concurrent_updates} at once`);
  return pool.name + (pool.description ? ` — ${pool.description}` : '') + (parts.length ? ` (${parts.join(', ')})` : '');
}

// changeDialog shows what a change does (from a dry run) and asks to go
// on, with an optional reason for the settings history. It resolves to
// null, or to { fullRefresh, reason }.
function changeDialog(title, result, { okLabel, reasonHint = 'Optional: why, for the settings history' }) {
  return new Promise((resolve) => {
    const lines = [];
    if (result.trigger_changed) lines.push('The trigger changes at once.');
    if (result.compute_changed) lines.push('The next update runs in the new compute pool.');
    if (result.run_as_changed) lines.push(`The next update runs as ${result.run_as || 'default'}. Only an admin can make this change.`);
    if (!result.definition_changed) lines.push(result.trigger_changed || result.compute_changed ? 'The definition stays the same: no update is needed.' : 'Nothing changes the definition.');
    else lines.push('The definition changes: one update applies it.');
    const rows = (result.changes || []).map(changeItem);
    const refresh = h('input', { type: 'checkbox', id: 'change-refresh' });
    const reason = h('input', { class: 'input change-reason', maxlength: 500, placeholder: reasonHint });
    const dialog = h('dialog', { class: 'modal settings-dialog', 'aria-label': title },
      h('h3', null, title),
      lines.map((line) => h('p', null, line)),
      rows.length ? h('ul', { class: 'change-list' }, rows) : null,
      result.changes_unknown ? h('p', { class: 'muted' }, 'What each table does is not known yet: ' + result.changes_unknown) : null,
      result.needs_full_refresh ? h('div', { class: 'warn-box' }, h('label', { class: 'row', for: 'change-refresh' }, refresh,
        'A change is breaking. Rebuild the pipeline and the pipelines downstream with a full refresh.')) : null,
      h('div', { class: 'change-reason-field' }, field('Reason', reason)),
      h('div', { class: 'row' },
        h('button', { class: 'btn', type: 'button', onclick: () => dialog.close() }, 'Cancel'),
        h('button', { class: 'btn primary', type: 'button', onclick: () => {
          if (result.needs_full_refresh && !refresh.checked) { toast('A breaking change needs a full refresh: tick the box, or change the setting back', true); return; }
          dialog.close('confirm');
        } }, okLabel)));
    dialog.addEventListener('close', () => {
      dialog.remove();
      resolve(dialog.returnValue === 'confirm' ? { fullRefresh: refresh.checked, reason: reason.value.trim() } : null);
    });
    document.body.append(dialog);
    dialog.showModal();
  });
}

// ---- history ----------------------------------------------------------------

const ACTION_TEXT = { set: 'saved', reset: 'reset to stream.yaml', rollback: 'rolled back', imported: 'found at start' };

// historySection lists the saved versions of a pipeline's settings, newest
// first: who saved each (the name of the token used), when, why, and what
// it changed. Any two versions can be compared field by field. Roll back
// saves an old version again as a new one: it first shows what the change
// does (a dry run), then sends the version the page read in If-Match, as a
// save does. current() returns the settings the page shows (version,
// history_version); onChange runs after a rollback; onRefused gets an
// error and returns true when it handled it (a 412). locked, when set,
// says why the caller's role cannot roll back: the buttons are off, with
// it as their tooltip.
export function historySection(name, { current, readOnly = false, locked = '', onChange, onRefused = () => false }) {
  const body = h('div', { class: 'stack settings-history' }, h('div', { class: 'muted' }, 'Loading the history…'));
  const section = card('History', body, { hint: 'every saved version, newest first' });
  let versions = [];
  let selected = null;
  const diffBox = h('div', { class: 'history-diff', 'aria-live': 'polite' });
  const label = (version) => (version === 0 ? 'stream.yaml' : '#' + version);

  async function showDiff(entry, against = entry.previous) {
    selected = entry.version;
    paintList();
    const compare = h('select', { class: 'sel', 'aria-label': 'Compare with', onchange: (event) => showDiff(entry, Number(event.target.value)) },
      [0, ...versions.map((other) => other.version)].filter((other) => other !== entry.version).map((other) =>
        h('option', { value: other, selected: other === against || null }, other === 0 ? 'stream.yaml alone (no saved settings)' : 'version ' + other)));
    fill(diffBox, h('div', { class: 'muted' }, 'Loading the changes…'));
    let diff;
    try {
      diff = await api.settingsDiff(name, against, entry.version);
    } catch (error) {
      fill(diffBox, h('div', { class: 'error-box' }, error.message));
      return;
    }
    const changeTable = (changes) => table([
      { label: 'Setting', render: (change) => h('span', { class: 'mono' }, change.field) },
      { label: label(against), render: (change) => valueCell(change.from) },
      { label: label(entry.version), wide: true, render: (change) => valueCell(change.to) },
    ], changes, { compact: true, records: true });
    const effective = diff.effective || [], saved = diff.saved || [];
    fill(diffBox,
      h('div', { class: 'row history-diff-head' }, h('h3', null, `Version ${entry.version} compared with`), compare),
      effective.length || saved.length ? null : h('p', { class: 'muted' }, 'No setting differs.'),
      effective.length ? [h('p', { class: 'sub' }, 'In effect'), changeTable(effective)] : null,
      saved.length && !same(saved, effective) ? [h('p', { class: 'sub' }, 'Saved layer (what was saved over stream.yaml)'), changeTable(saved)] : null);
  }

  async function rollBack(entry) {
    const view = current();
    let result;
    try {
      result = await api.rollbackSettings(name, entry.version, { dryRun: true, version: view.version });
    } catch (error) {
      if (!onRefused(error)) toast(error.message, true);
      return;
    }
    const decision = await changeDialog(`Roll back to version ${entry.version}`, result,
      { okLabel: 'Roll back', reasonHint: `Optional: why (default: roll back to version ${entry.version})` });
    if (!decision) return;
    try {
      const saved = await api.rollbackSettings(name, entry.version, { fullRefresh: decision.fullRefresh, reason: decision.reason, version: view.version });
      const what = saved.history_version ? `rolled back to version ${entry.version} as version ${saved.history_version}` : `rolled back to version ${entry.version}`;
      toast(saved.pending ? `${name}: ${what}; it applies when the pipeline is idle` : `${name}: ${what}`);
      api.invalidate('/api/');
      onChange && onChange();
    } catch (error) {
      if (!onRefused(error)) toast(error.message, true);
    }
  }

  function paintList() {
    const inEffect = current().history_version;
    if (!versions.length) {
      fill(body, emptyState('No saved versions yet', 'Each save, reset or rollback is kept here, with who made it and why.'));
      return;
    }
    const cols = [
      { label: 'Version', render: (entry) => h('div', null, h('span', { class: 'name' }, '#' + entry.version),
        entry.version === inEffect ? h('span', { class: 'source-tag source-saved history-current' }, 'in effect') : null) },
      { label: 'Saved', render: (entry) => h('div', { title: fmtTime(entry.time, true) }, fmtTime(entry.time), h('div', { class: 'sub' }, fmtAgo(entry.time))) },
      { label: 'By', render: (entry) => entry.actor ? h('span', { class: 'history-actor' }, entry.actor) : h('span', { class: 'muted' }, '—') },
      { label: 'Change', render: (entry) => h('div', null, ACTION_TEXT[entry.action] || entry.action,
        entry.action === 'rollback' ? ' to ' + label(entry.restores || 0) : null,
        entry.full_refresh ? h('div', { class: 'sub' }, 'with a full refresh') : null) },
      { label: 'Reason', wide: true, render: (entry) => entry.reason ? entry.reason : h('span', { class: 'muted' }, 'none given') },
      { label: '', render: (entry) => h('div', { class: 'row history-actions' },
        h('button', { class: 'btn sm', type: 'button', 'aria-pressed': String(entry.version === selected),
          'aria-label': `Show the changes of version ${entry.version}`, onclick: () => showDiff(entry) }, 'Changes'),
        readOnly || entry.version === inEffect ? null : h('button', { class: 'btn sm', type: 'button', disabled: !!locked || null, title: locked || null,
          'data-needs-role': locked ? 'editor' : null, 'aria-label': `Roll back to version ${entry.version}`, onclick: () => rollBack(entry) }, 'Roll back')) },
    ];
    fill(body, table(cols, versions, { records: true, compact: true, selected: (entry) => entry.version === selected }), diffBox);
  }

  api.settingsHistory(name).then((history) => {
    versions = history.versions || [];
    paintList();
    if (history.keep && versions.length >= history.keep) {
      body.append(h('div', { class: 'sub muted' }, `The history keeps the last ${history.keep} versions (history.settings_versions in stream.yaml).`));
    }
  }).catch((error) => fill(body, h('div', { class: 'error-box' }, 'The history could not be read: ' + error.message)));
  return section;
}

// valueCell shows one value of a diff; a value that is not set is a dash.
function valueCell(value) {
  if (value === undefined || value === null) return h('span', { class: 'muted', title: 'not set' }, '—');
  return h('span', { class: 'mono' }, typeof value === 'string' ? value : JSON.stringify(value));
}

const decisionText = (decision) => ({
  new: 'new table', unchanged: 'unchanged', schema_grew: 'new columns', recompute: 'computed again from its sources',
  new_data_only: 'applies to new data only', breaking: 'breaking: needs a full refresh', full_refresh: 'full refresh',
  keep: 'kept: not computed again',
}[decision] || decision);

// changeItem lists what a planned change does to one table: the decision,
// the category of the change (ADR-0035) and the reason.
function changeItem(change) {
  return h('li', null, h('b', null, change.table), ': ', decisionText(change.decision), ' ', categoryChip(change.category),
    change.reason ? h('span', { class: 'muted' }, ' — ' + change.reason) : null);
}

// runWithDialog runs one update with settings of its own: parameter values,
// compute, parallelism. The pipeline's saved settings come back as soon as
// the run ends. view is the pipeline's settings, or null to fetch them.
export async function runWithDialog(name, view, after) {
  if (!view) {
    try { view = await api.settings(name); } catch (error) { toast(error.message, true); return; }
  }
  const sqlPipeline = (view.editable || []).includes('parameters');
  const inputs = new Map();
  const paramRows = sqlPipeline ? view.parameters.map((item) => {
    const type = item.type || 'string';
    const input = h('input', { class: 'input mono', value: item.value, placeholder: TYPE_EXAMPLE[type] || '',
      'aria-label': `Value of ${item.name} (${type})` });
    inputs.set(item.name, { input, value: item.value, type });
    return field(`{{${item.name}}} (${type})`, input);
  }) : [];
  // problems lists the values that do not fit their types, and marks
  // their inputs.
  const problems = () => {
    const out = [];
    for (const [key, { input, value, type }] of inputs) {
      const problem = input.value === value ? '' : checkValue(type, input.value);
      input.classList.toggle('invalid', Boolean(problem));
      input.setAttribute('aria-invalid', problem ? 'true' : 'false');
      if (problem) out.push(`{{${key}}}: ${problem}`);
    }
    return out;
  };
  const pool = h('select', { class: 'sel' }, (view.pools || []).map((option) => h('option', { value: option.name, selected: option.name === view.effective.compute || null }, poolLabel(option))));
  const parallelism = sqlPipeline ? h('input', { class: 'input', inputmode: 'numeric', placeholder: String(view.effective.parallelism || 'pool or engine default') }) : null;
  const refresh = h('input', { type: 'checkbox', id: 'run-refresh' });
  const preview = h('div', { class: 'run-preview' });
  const body = () => {
    const out = {};
    const parameters = {};
    for (const [key, { input, value }] of inputs) if (input.value !== value) parameters[key] = input.value;
    if (Object.keys(parameters).length) out.parameters = parameters;
    if (pool.value !== view.effective.compute) out.compute = pool.value;
    if (parallelism && parallelism.value.trim() !== '') out.parallelism = Number(parallelism.value.trim());
    return out;
  };
  const describe = (result) => {
    const parts = [];
    const changeList = (changes) => h('ul', { class: 'change-list' }, changes.map(changeItem));
    parts.push(h('p', null, result.definition_changed ? 'This run uses its own definition. The saved one is back as soon as the run ends.' : 'The definition stays the same.'));
    if (result.compute_changed) parts.push(h('p', null, 'This run waits for a slot in the chosen pool.'));
    if ((result.changes || []).length) parts.push(h('p', { class: 'sub' }, 'During this run'), changeList(result.changes));
    if ((result.revert_changes || []).length) parts.push(h('p', { class: 'sub' }, 'At the next update, with the saved settings'), changeList(result.revert_changes));
    if ((result.warnings || []).length) parts.push(h('ul', { class: 'muted' }, result.warnings.map((warning) => h('li', null, warning))));
    if (result.changes_unknown) parts.push(h('p', { class: 'muted' }, 'What each table does is not known yet: ' + result.changes_unknown));
    if (result.needs_full_refresh) parts.push(h('div', { class: 'warn-box' }, 'A change is breaking: tick full refresh to run it.'));
    if ((result.revert_changes || []).some((change) => change.decision === 'breaking')) parts.push(h('div', { class: 'warn-box' }, h('b', null, 'This run is refused. '), result.message || 'The saved settings could not come back without a full refresh.'));
    fill(preview, parts);
  };
  const dialog = h('dialog', { class: 'modal settings-dialog', 'aria-label': 'Run with settings' },
    h('h3', null, `Run ${name} with…`),
    h('p', null, 'Settings for this run alone. The saved settings stay as they are and come back as soon as the run ends.'),
    paramRows.length ? h('div', { class: 'stack run-params' }, paramRows) : null,
    h('div', { class: 'grid g2' }, field('Compute pool', pool), parallelism ? field('Parallelism', parallelism) : null),
    h('label', { class: 'row', for: 'run-refresh' }, refresh, 'Full refresh (rebuild the tables, and the pipelines downstream)'),
    preview,
    h('div', { class: 'row' },
      h('button', { class: 'btn', type: 'button', onclick: () => dialog.close() }, 'Cancel'),
      h('button', { class: 'btn', type: 'button', onclick: async () => {
        const refused = problems();
        if (refused.length) { toast(refused.join(' '), true); return; }
        try { describe(await api.runWith(name, body(), { dryRun: true, fullRefresh: refresh.checked })); } catch (error) { toast(error.message, true); }
      } }, 'Preview'),
      h('button', { class: 'btn primary', type: 'button', onclick: async () => {
        const refused = problems();
        if (refused.length) { toast(refused.join(' '), true); return; }
        try {
          const result = await api.runWith(name, body(), { fullRefresh: refresh.checked });
          toast(`${name}: update ${result.update_id ? '#' + result.update_id + ' ' : ''}queued`);
          api.invalidate('/api/');
          dialog.close();
          after && after();
        } catch (error) {
          if (error.body && (error.body.needs_full_refresh || error.body.revert_changes)) describe(error.body);
          toast(error.message, true);
        }
      } }, 'Run')));
  dialog.addEventListener('close', () => dialog.remove());
  document.body.append(dialog);
  dialog.showModal();
}
