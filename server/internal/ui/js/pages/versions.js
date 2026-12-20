// The tools of a table's Versions tab: its tags (versions pinned by name,
// which clean-up keeps) and a keyed comparison of two versions.
//
// The table page paints the tab again on every live event. These tools are
// built once per page and only told about the new table detail, so a tag
// name or a comparison that is half typed survives the repaint.

import { h, fmtInt, fmtTime, fmtAgo, plural } from '../util.js';
import * as api from '../api.js';
import { card, table, field, confirmDialog, toast } from '../components.js';

const KEY_SOURCE_LABEL = {
  given: 'the columns you gave',
  'contract keys': 'the table’s primary key',
  'auto cdc keys': 'the AUTO CDC keys',
  'whole row': 'the whole row (the table has no key)',
};

// cellText shows one value of a diff sample.
function cellText(value) {
  if (value === null || value === undefined) return 'null';
  return typeof value === 'string' ? value : JSON.stringify(value);
}
const keyText = (key) => (key || []).map(cellText).join(', ');

// versionTools returns the tools element and update, which takes the table
// detail each time the page loads it. reload makes the page read the table
// again after a tag changes.
export function versionTools(pname, tname, { reload } = {}) {
  // Fixtures cannot save a tag, so the form is not shown. A caller whose
  // role cannot create or delete a tag (the editor role, server/API.md
  // "Roles") sees the controls off, with a tooltip naming the role.
  const showForm = !api.FIXTURES;
  const allowed = () => api.can('editor', pname);
  const access = () => (allowed() ? {} : { disabled: true, title: api.whyNot('editor', pname), 'data-needs-role': 'editor' });

  // ---- tags ----
  const tagList = h('div');
  const tagName = h('input', { class: 'input mono', name: 'tag-name', maxlength: 64, placeholder: 'release-2026-12', autocomplete: 'off' });
  const tagVersion = h('select', { class: 'sel', name: 'tag-version' });
  const tagNote = h('input', { class: 'input', name: 'tag-note', maxlength: 500, placeholder: 'why keep this version (optional)' });
  const tagProblem = h('div', { class: 'error', role: 'alert' });
  const createButton = h('button', { class: 'btn primary', type: 'submit' }, 'Create tag');
  const tagForm = h('form', { class: 'tag-form', onsubmit: (event) => { event.preventDefault(); createTag(); } },
    h('div', { class: 'grid g2' }, field('Name', tagName), field('Version', tagVersion)),
    field('Note', tagNote),
    tagProblem,
    h('div', { class: 'row' }, createButton));

  async function createTag() {
    const name = tagName.value.trim();
    tagProblem.textContent = '';
    if (!name) { tagProblem.textContent = 'Give the tag a name.'; tagName.focus(); return; }
    createButton.disabled = true;
    try {
      const created = await api.createTag(pname, tname, { name, version: Number(tagVersion.value) || 0, note: tagNote.value.trim() });
      tagName.value = '';
      tagNote.value = '';
      toast(`Tagged version ${created.version} as ${created.name}`);
      api.invalidate(`/api/tables/${encodeURIComponent(pname)}/${encodeURIComponent(tname)}`);
      await reload?.();
    } catch (error) {
      tagProblem.textContent = error.message;
    } finally {
      createButton.disabled = !allowed();
    }
  }

  async function deleteTag(tag) {
    const sure = await confirmDialog(`Delete tag ${tag.name}?`,
      `Version ${tag.version} is then no longer pinned: a later clean-up may delete its files.`, 'Delete tag', true);
    if (!sure) return;
    try {
      await api.deleteTag(pname, tname, tag.name);
      toast(`Deleted tag ${tag.name}`);
      api.invalidate(`/api/tables/${encodeURIComponent(pname)}/${encodeURIComponent(tname)}`);
      await reload?.();
    } catch (error) {
      toast(`Cannot delete tag ${tag.name}: ${error.message}`, true);
    }
  }

  function paintTags(tags) {
    const columns = [
      { label: 'Tag', render: (tag) => h('span', { class: 'chip mono' }, tag.name) },
      { label: 'Version', render: (tag) => h('b', null, 'v' + tag.version) },
      { label: 'Created', render: (tag) => (tag.created ? h('span', { title: fmtTime(tag.created, true) }, fmtAgo(tag.created)) : '—') },
      { label: 'By', render: (tag) => tag.created_by || '—' },
      { label: 'Note', render: (tag) => h('span', { class: 'muted' }, tag.note || '') },
    ];
    if (showForm) {
      columns.push({ label: '', render: (tag) => h('button', { class: 'btn', type: 'button', 'aria-label': `Delete tag ${tag.name}`, ...access(), onclick: () => deleteTag(tag) }, 'Delete') });
    }
    tagList.replaceChildren(table(columns, tags, { compact: true, empty: 'No tags. A tag keeps a version readable after clean-up.' }));
  }

  // ---- compare ----
  const fromSelect = h('select', { class: 'sel', name: 'diff-from' });
  const toSelect = h('select', { class: 'sel', name: 'diff-to' });
  const keyInput = h('input', { class: 'input mono', name: 'diff-key', autocomplete: 'off' });
  const keyHelp = h('div', { class: 'help' });
  const compareButton = h('button', { class: 'btn primary', type: 'submit' }, 'Compare');
  const result = h('div', { class: 'diff-result', 'aria-live': 'polite' });
  const compareForm = h('form', { class: 'compare-form', onsubmit: (event) => { event.preventDefault(); compare(); } },
    h('div', { class: 'grid g2' }, field('From version', fromSelect), field('To version', toSelect)),
    h('div', { class: 'field' }, h('label', { for: 'diff-key' }, 'Key columns'), keyInput, keyHelp),
    h('div', { class: 'row' }, compareButton));
  keyInput.id = 'diff-key';

  let asked = 0;
  async function compare() {
    const from = Number(fromSelect.value), to = Number(toSelect.value);
    const key = keyInput.value.split(',').map((name) => name.trim()).filter(Boolean);
    const ask = ++asked;
    compareButton.disabled = true;
    result.replaceChildren(h('div', { class: 'muted' }, `Comparing v${from} with v${to}…`));
    try {
      const diff = await api.diffVersions(pname, tname, { from, to, key });
      if (ask === asked) result.replaceChildren(diffView(diff));
    } catch (error) {
      if (ask === asked) result.replaceChildren(h('div', { class: 'error', role: 'alert' }, error.message));
    } finally {
      if (ask === asked) compareButton.disabled = false;
    }
  }

  // fillVersions sets the options of a version select, keeping the choice
  // when that version is still there.
  function fillVersions(select, versions, fallback, latestOption) {
    const kept = select.value;
    const options = versions.map((version) => h('option', { value: String(version.version) },
      `v${version.version} · ${version.operation || 'commit'} · ${fmtTime(version.time, true)}`));
    if (latestOption) options.unshift(h('option', { value: '0' }, versions[0] ? `latest (v${versions[0].version})` : 'latest'));
    select.replaceChildren(...options);
    const values = [...select.options].map((option) => option.value);
    select.value = values.includes(kept) ? kept : fallback;
  }

  const tagsCard = card('Tags', h('div', null, tagList, showForm ? tagForm : null), { hint: 'clean-up keeps a tagged version' });
  const compareCard = card('Compare two versions', h('div', null, compareForm, result), { hint: 'a keyed diff: matched, changed, missing and extra keys' });
  const el = h('div', { class: 'version-tools' }, h('div', { style: { height: '16px' } }), tagsCard, h('div', { style: { height: '16px' } }), compareCard);

  function update(detail) {
    const versions = detail.versions || [];
    paintTags(detail.tags || []);
    // The role can change between loads (another token), so check it each time.
    const off = access();
    for (const control of [tagName, tagVersion, tagNote, createButton]) {
      control.disabled = !!off.disabled;
      if (off.disabled) { control.title = off.title; control.dataset.needsRole = 'editor'; } else { control.removeAttribute('title'); delete control.dataset.needsRole; }
    }
    fillVersions(tagVersion, versions, '0', true);
    fillVersions(fromSelect, versions, String((versions[1] || versions[0] || {}).version ?? ''), false);
    fillVersions(toSelect, versions, String((versions[0] || {}).version ?? ''), false);
    const key = detail.key || [];
    keyInput.placeholder = key.length ? key.join(', ') : 'whole row';
    keyHelp.textContent = key.length
      ? `Empty uses ${KEY_SOURCE_LABEL[detail.key_source] || 'the table’s key'}. Separate names with commas.`
      : 'The table has no key: empty compares whole rows. Separate names with commas.';
    compareButton.disabled = versions.length === 0;
  }

  return { el, update };
}

// diffView shows the result of a diff: the counts, then a sample of each
// group that is not empty.
function diffView(diff) {
  const counts = diff.counts || {};
  const samples = diff.samples || {};
  const columns = diff.columns || [];
  const summary = h('p', null,
    `v${diff.from} (${plural(diff.from_rows, 'row')}) → v${diff.to} (${plural(diff.to_rows, 'row')}), by `,
    h('span', { class: 'mono' }, (diff.key || []).join(', ')), ` · ${KEY_SOURCE_LABEL[diff.key_source] || diff.key_source || ''}`);
  const tiles = h('div', { class: 'kpis diff-counts' },
    [['Match', counts.match], ['Changed', counts.changed], ['Missing', counts.missing, 'in from, not in to'], ['Extra', counts.extra, 'in to, not in from'], ['Duplicate keys', counts.duplicate]]
      .map(([label, value, note]) => h('div', { class: 'kpi' }, h('div', { class: 'k' }, label), h('div', { class: 'v' }, fmtInt(value || 0)), note ? h('div', { class: 'd' }, note) : null)));
  const parts = [summary, tiles];
  const limit = diff.sample_limit;
  const heading = (title, shownCount, total) => h('h3', null, title, h('span', { class: 'muted' }, total > shownCount ? ` · first ${shownCount} of ${fmtInt(total)}` : ''));
  if ((samples.changed || []).length) {
    parts.push(heading('Changed', samples.changed.length, counts.changed), table([
      { label: 'Key', mono: true, render: (change) => keyText(change.key) },
      { label: 'Changes', render: (change) => h('div', null, (change.columns || []).map((name) => {
        const index = columns.indexOf(name);
        return h('div', { class: 'mono' }, `${name}: ${cellText(change.before?.[index])} → ${cellText(change.after?.[index])}`);
      })) },
    ], samples.changed, { compact: true }));
  }
  const rowsTable = (rows) => table([
    { label: 'Key', mono: true, render: (row) => keyText(row.key) },
    ...columns.map((name, index) => ({ label: name, mono: true, render: (row) => cellText(row.values?.[index]) })),
  ], rows, { compact: true });
  if ((samples.missing || []).length) parts.push(heading('Missing', samples.missing.length, counts.missing), rowsTable(samples.missing));
  if ((samples.extra || []).length) parts.push(heading('Extra', samples.extra.length, counts.extra), rowsTable(samples.extra));
  if ((samples.duplicate || []).length) {
    parts.push(heading('Duplicate keys', samples.duplicate.length, counts.duplicate), table([
      { label: 'Key', mono: true, render: (dup) => keyText(dup.key) },
      { label: `Rows in v${diff.from}`, num: true, render: (dup) => fmtInt(dup.from_rows) },
      { label: `Rows in v${diff.to}`, num: true, render: (dup) => fmtInt(dup.to_rows) },
    ], samples.duplicate, { compact: true }));
  }
  if (!counts.changed && !counts.missing && !counts.extra && !counts.duplicate) parts.push(h('p', { class: 'muted' }, 'The two versions hold the same rows.'));
  if (limit) parts.push(h('p', { class: 'muted' }, `Each sample shows at most ${limit} keys, in key order.`));
  return h('div', null, parts);
}
