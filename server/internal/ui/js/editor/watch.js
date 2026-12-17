// Deploy requests an update but returns no update ID. Follow the first
// newer pipeline update we observe, without attributing it to a revision.
import * as api from '../api.js';
import { h } from '../util.js';
import { pipelineLink, stateBadge, updateLink } from '../components.js';

export async function watchNext(pipeline) {
  const path = '/api/pipelines/' + encodeURIComponent(pipeline) + '/updates';
  let previous;
  try {
    const history = await api.get(path + '?limit=1', { signal: AbortSignal.timeout(2500) });
    previous = BigInt(history.updates[0]?.id ?? 0);
  } catch {
    // History is advisory. If unavailable, only follow fresh live starts.
  }

  const el = h('div', { class: 'ed-change-head', role: 'status' },
    previous == null ? 'History unavailable. Watching for a live update…' : 'Waiting for the next update…',
    pipelineLink(pipeline, 'View pipeline'));
  let current;
  let stopped = false;
  let finished = false;
  let render;
  let frame;
  const decisions = new Map();
  function decision(table, kind, reason) {
    if (!table || !kind || stopped) return;
    decisions.set(table, { table, decision: kind, reason: reason || '' });
    if (render && !frame) frame = requestAnimationFrame(() => {
      frame = null;
      render([...decisions.values()]);
    });
  }

  function observe(update) {
    if (stopped || finished || !update?.id || !update.state) return;
    if (current && current.id !== update.id) return;
    if (previous != null && BigInt(update.id) <= previous) return;
    if (!current && previous == null && !['queued', 'running'].includes(update.state)) return;
    if (current?.state === update.state) return;
    current = update;
    el.replaceChildren(updateLink(pipeline, update.id, 'Pipeline update #' + update.id),
      stateBadge(update.state));
    if (update.error) el.append(h('div', { class: 'ed-breaking' }, update.error.message || String(update.error)));
    else if (update.message) el.append(h('div', null, update.message));
    if (update.ended || ['completed', 'failed', 'canceled', 'waiting'].includes(update.state)) {
      finished = true;
      unsubscribe();
      // Recover decisions missed during a disconnect or a very fast run.
      api.update(pipeline, update.id).then(detail => {
        for (const flow of detail.flows || []) decision(flow.table, flow.decision?.kind, flow.decision?.reason);
      }).catch(() => { /* The summary still links to the update. */ });
    }
  }

  async function catchUp() {
    if (finished || stopped || (previous == null && !current)) return;
    const before = current;
    try {
      const result = await api.get(path + '?limit=20');
      if (current !== before) return; // Live events overtook this response.
      const next = result.updates.findLast(update =>
        current ? current.id === update.id : BigInt(update.id) > previous);
      observe(next);
    } catch { /* Live delivery continues even when history is unavailable. */ }
  }

  // Subscribe before POST. Even a short run can finish before the reply.
  const unsubscribe = api.onLive(({ type, data }) => {
    if (type === 'reconnected') return catchUp();
    if (data?.pipeline !== pipeline) return;
    if (type === 'update') observe(data);
    if (type === 'event' && data.type === 'table_decision' && data.update_id === current?.id) {
      decision(data.table, data.decision, data.message);
    }
  });
  return {
    el,
    show(onDecisions) {
      render = onDecisions;
      render([...decisions.values()]);
      catchUp();
    },
    stop() {
      stopped = true;
      unsubscribe();
      cancelAnimationFrame(frame);
    },
  };
}
