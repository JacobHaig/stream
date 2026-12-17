import { h } from '../util.js';

// Refreshes can move existing elements (the graph and section menu) or
// rebuild them (table links and controls). Restore only the same target.
// Its position alone isn't enough when new updates arrive at the top.
export function repaint(host, draw) {
  const active = document.activeElement;
  if (!host.contains(active)) return draw();
  const attr = ['data-focus', 'data-option', 'data-flow', 'href', 'aria-label'].find(name => active.hasAttribute(name));
  const selector = attr && active.localName + '[' + attr + '="' + CSS.escape(active.getAttribute(attr)) + '"]';
  const index = selector && [...host.querySelectorAll(selector)].indexOf(active);
  draw();
  if (document.activeElement !== document.body) return;
  const next = active.isConnected ? active : selector && host.querySelectorAll(selector)[index];
  next?.focus({ preventScroll: true });
}

// liveReloader re-runs a page's load function when live events arrive
// (throttled), on reconnect, and optionally on a timer so relative times stay
// fresh. Leave the last snapshot visible when a refresh fails.

export function liveReloader(load, o = {}) {
  let pending = false, timer = null, last = 0, dead = false;
  let warning, loading = false, again = false;
  const minGap = o.minGap || 1200;
  const run = async () => {
    if (dead) return;
    clearTimeout(timer);
    pending = false;
    // Each page paints inside load(). Keep one request in flight and
    // combine triggers during it into one read of the latest state.
    if (loading) {
      again = true;
      return;
    }
    loading = true;
    try {
      do {
        again = false;
        last = Date.now();
        await refresh();
      } while (again && !dead);
    } finally {
      loading = false;
    }
  };
  async function refresh() {
    try {
      await load();
      warning?.remove();
    } catch (error) {
      if (dead || again) return;
      if (!o.host) { console.warn('reload failed', error); return; }
      if (!warning) warning = h('div', { class: 'warn-box refresh-warning', role: 'alert' },
        h('div', null, h('strong', null, 'Refresh failed. Showing the last available data.'), h('div')),
        h('button', { class: 'btn sm', onclick: run }, 'Retry'));
      warning.firstElementChild.lastElementChild.textContent = error.message;
      if (!warning.isConnected) o.host.before(warning);
    }
  }
  const schedule = () => {
    if (pending || dead) return;
    pending = true;
    const wait = Math.max(0, minGap - (Date.now() - last));
    timer = setTimeout(run, wait);
  };
  const tick = o.tick ? setInterval(() => { if (!document.hidden) schedule(); }, o.tick) : null;
  return {
    onLive(ev) {
      if (ev.type === 'metrics' && !o.metrics) return;
      if (o.filter && !o.filter(ev)) return;
      schedule();
    },
    destroy() { dead = true; warning?.remove(); clearTimeout(timer); if (tick) clearInterval(tick); },
    now: run,
  };
}
