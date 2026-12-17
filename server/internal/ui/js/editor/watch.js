// Deploy may finish before its response arrives. Subscribe first, then
// read the exact update, including decisions missed on the live stream.
import * as api from '../api.js';
import { h } from '../util.js';
import { stateBadge, updateLink } from '../components.js';

export function watchUpdate(pipeline, updateID, render) {
  const path = '/api/pipelines/' + encodeURIComponent(pipeline) + '/updates/' + updateID;
  const status = h('span', null, 'Checking status…');
  const el = h('div', { class: 'ed-change-head', role: 'status' },
    updateLink(pipeline, updateID, 'Update #' + updateID), status);
  const decisions = new Map();
  let frame;
  let state;
  let finished = false;
  let lookup;
  let retry;

  function decision(table, kind, reason) {
    if (!table || !kind) return;
    decisions.set(table, { table, decision: kind, reason: reason || '' });
    if (!frame) frame = requestAnimationFrame(() => {
      frame = null;
      render([...decisions.values()]);
    });
  }

  function observe(update) {
    // Replayed events and slow reads must never move the run backwards.
    if (finished || !update.state || (state === 'running' && update.state === 'queued')) return;
    state = update.state;
    status.replaceChildren(stateBadge(state));
    if (update.error) status.append(h('div', { class: 'ed-breaking' }, update.error.message || String(update.error)));
    else if (update.message) status.append(h('div', null, update.message));
    finished = ['completed', 'failed', 'canceled', 'waiting'].includes(state);
  }

  async function catchUp() {
    clearTimeout(retry);
    lookup?.abort();
    lookup = new AbortController();
    const { signal } = lookup;
    try {
      // Read the wire IDs as strings, without normalization or cached state.
      const detail = await api.get(path, { signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]) });
      if (signal.aborted || detail.pipeline !== pipeline || detail.id !== updateID || !detail.state) return;
      if (finished && detail.state !== state) return;
      observe(detail);
      if (finished) unsubscribe();
      for (const flow of detail.flows || []) {
        // An open snapshot may predate a decision already seen live.
        if (finished || !decisions.has(flow.table)) {
          decision(flow.table, flow.decision?.kind, flow.decision?.reason);
        }
      }
    } catch {
      if (!signal.aborted && !state) status.textContent = 'Status unavailable. Retrying…';
    } finally {
      // A lost final event need not cause a disconnect.
      if (!signal.aborted && !finished) retry = setTimeout(catchUp, 5000);
    }
  }

  const unsubscribe = api.onLive(({ type, data }) => {
    if (type === 'reconnected') return catchUp();
    if (finished || data?.pipeline !== pipeline) return;
    if (type === 'update' && data.id === updateID) {
      observe(data);
      if (finished) catchUp();
    }
    if (type === 'event' && data.type === 'table_decision' && data.update_id === updateID) {
      decision(data.table, data.decision, data.message);
    }
  });
  catchUp();
  return {
    el,
    stop() {
      unsubscribe();
      lookup.abort();
      clearTimeout(retry);
      cancelAnimationFrame(frame);
    },
  };
}
