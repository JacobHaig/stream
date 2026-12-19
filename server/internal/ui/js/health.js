// The health of a pipeline, as a person running jobs asks about it: is it
// running, queued, waiting for input, failed, late, paused or held by its
// budget, or none of these. The Overview tiles and the state chips on the
// Pipelines page use the same tests, so a tile and the list it opens agree.
// A pipeline can be in more than one group: a paused pipeline can be late.

import { worstFreshness } from './components.js';

const late = (pipeline) => {
  const worst = worstFreshness(pipeline.freshness);
  return !!worst && worst.level !== 'ok';
};
const running = (pipeline) => !!pipeline.current_update || pipeline.state === 'running' || pipeline.state === 'recomputing';
const failed = (pipeline) => pipeline.state === 'failed';
const paused = (pipeline) => pipeline.state === 'paused' || !!pipeline.paused;
const held = (pipeline) => !!pipeline.budget?.held;
const waiting = (pipeline) => pipeline.state === 'waiting';

// tone is the state whose colour the tile's number takes when it is not 0.
export const HEALTH = [
  { id: 'running', label: 'Running', tone: 'running', test: running },
  { id: 'queued', label: 'Queued', tone: null, test: (pipeline) => pipeline.state === 'queued' || !!pipeline.queued },
  { id: 'waiting', label: 'Waiting', tone: 'waiting', test: waiting, title: 'waiting for input from a source or an upstream table' },
  { id: 'failed', label: 'Failed', tone: 'failed', test: failed },
  { id: 'late', label: 'Late', tone: 'waiting', test: late, title: 'a table is past or near its freshness bound' },
  { id: 'paused', label: 'Paused', tone: null, test: paused },
  { id: 'held', label: 'Held by budget', tone: 'failed', test: held, optional: true },
  { id: 'healthy', label: 'Healthy', tone: 'ok', title: 'not failed, late, waiting, paused or held',
    test: (pipeline) => !failed(pipeline) && !late(pipeline) && !paused(pipeline) && !held(pipeline) && !waiting(pipeline) },
];

export const healthById = (id) => HEALTH.find((group) => group.id === id) || null;

// healthGroups returns each group with its pipelines. An optional group
// (held) is left out when no pipeline declares a budget.
export function healthGroups(pipelines) {
  const budgets = pipelines.some((pipeline) => pipeline.budget);
  return HEALTH.filter((group) => !group.optional || budgets)
    .map((group) => ({ ...group, pipelines: pipelines.filter(group.test) }));
}
