// The Maintenance tab of a table: the history the table keeps, and when
// each maintenance tier runs, with its last run. The settings are table
// properties (TBLPROPERTIES), so this tab shows them and does not change
// them: see ADR-0036.
import { h, fmtTime, fmtAgo } from '../util.js';
import { card, table } from '../components.js';

// TIERS names each tier for people, and says what it does.
export const TIERS = {
  compact_light: { label: 'Light compaction', does: 'packs small files and writes a checkpoint, when the table crosses the thresholds' },
  compact_full: { label: 'Full compaction', does: 'packs every run of small files and writes a checkpoint' },
  expire_snapshots: { label: 'Snapshot expiry', does: 'deletes the log entries of versions the history no longer keeps' },
  remove_orphans: { label: 'Orphan-file clean-up', does: 'deletes the data files no kept version reads' },
};

// scheduleText says when a tier runs, from its schedule: off, window or an
// interval such as "6 hours".
export function scheduleText(schedule, afterWrites, tier) {
  const dropped = afterWrites && (tier === 'expire_snapshots' || tier === 'remove_orphans');
  if (schedule === 'window') return 'once in each maintenance window';
  if (schedule && schedule !== 'off') return 'every ' + schedule + ', when the pipeline is idle';
  return dropped ? 'after writes (retention)' : 'off';
}

// maintenancePane is the body of the tab for one table detail.
export function maintenancePane(t) {
  const m = t.maintenance || { tiers: [] };
  const tiers = m.tiers || [];
  const on = tiers.some((tier) => tier.schedule && tier.schedule !== 'off');
  const facts = h('dl', { class: 'ov-facts maintenance-facts' },
    h('div', null, h('dt', null, 'Keeps'), h('dd', null, m.keeps || 'the default history')),
    h('div', null, h('dt', null, 'Latest versions'), h('dd', null, m.keep_versions ? String(m.keep_versions) : '—')),
    h('div', null, h('dt', null, 'Time span'), h('dd', null, m.keep_for || '—')),
    h('div', null, h('dt', null, 'After writes'), h('dd', null, m.after_writes ? 'old history is dropped' : 'nothing is dropped')));
  const rows = tiers.map((tier) => ({ ...tier, info: TIERS[tier.tier] || { label: tier.tier, does: '' } }));
  const grid = table([
    { label: 'Tier', render: (tier) => h('div', null, h('b', null, tier.info.label), h('div', { class: 'muted tier-does' }, tier.info.does)) },
    { label: 'Runs', render: (tier) => h('span', { class: ['chip', 'tier-schedule', tier.schedule === 'off' ? 'off' : null] }, scheduleText(tier.schedule, m.after_writes, tier.tier)) },
    { label: 'Last run', render: (tier) => (tier.last ? h('span', { title: fmtTime(tier.last.ended, true) }, fmtAgo(tier.last.ended)) : h('span', { class: 'muted' }, 'never')) },
    { label: 'Result', render: (tier) => (!tier.last ? '' : tier.last.error
      ? h('span', { class: 'tier-error' }, tier.last.error)
      : h('span', { class: 'muted' }, tier.last.summary)) },
  ], rows, { compact: true, rowClass: (tier) => 'tier-' + tier.tier });
  return h('div', { class: 'stack maintenance-pane' },
    m.error ? h('div', { class: 'error-box' }, h('b', null, 'Cannot read the settings'), h('span', null, m.error)) : null,
    card('History', facts, { hint: 'pipelines.retention.versions and pipelines.retention.duration; a tag keeps its version' }),
    card('Maintenance tiers', grid, {
      flush: true,
      hint: on ? 'runs while the pipeline is idle' : "opt in per tier, such as TBLPROPERTIES ('pipelines.maintenance.compact_light' = '1 hour')",
    }));
}
