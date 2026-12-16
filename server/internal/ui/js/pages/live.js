// liveReloader re-runs a page's load function when live events arrive
// (throttled), on reconnect, and optionally on a timer so relative times stay
// fresh. Errors during a background reload are logged, not shown.

export function liveReloader(load, o = {}) {
  let pending = false, timer = null, last = 0, dead = false;
  const minGap = o.minGap || 1200;
  const run = async () => {
    if (dead) return;
    pending = false; last = Date.now();
    try { await load(); } catch (e) { console.warn('reload failed', e); }
  };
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
    destroy() { dead = true; clearTimeout(timer); if (tick) clearInterval(tick); },
    now: run,
  };
}
