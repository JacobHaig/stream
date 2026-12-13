// Hand-written SVG charts: line/area (time series), bars, sparklines, meters.
// Charts size themselves to their container and redraw when it resizes.

import { h, s, clear, fmtClock, fmtNum, fmtBytes, fmtTime, esc } from './util.js';

// axisLabel keeps one unit down an axis. A formatter that picks its unit per
// value reads "6.00 s" above "0 ms"; zero carries no unit, so it never
// disagrees with the ticks above it.
const axisLabel = (value, format) => (value === 0 ? '0' : format(value));

// ---- shared tooltip -----------------------------------------------------------

let tipEl;
export function showTip(html, x, y) {
  if (!tipEl) { tipEl = h('div', { class: 'tooltip', role: 'tooltip' }); document.body.append(tipEl); }
  tipEl.innerHTML = html;
  tipEl.style.display = 'block';
  const r = tipEl.getBoundingClientRect();
  let left = x + 14, top = y + 14;
  if (left + r.width > innerWidth - 8) left = x - r.width - 14;
  if (top + r.height > innerHeight - 8) top = y - r.height - 14;
  tipEl.style.left = Math.max(8, left) + 'px';
  tipEl.style.top = Math.max(8, top) + 'px';
}
export function hideTip() { if (tipEl) tipEl.style.display = 'none'; }

// tip attaches a hover tooltip to an element; html is a string or a function.
export function tip(el, html) {
  el.addEventListener('mousemove', (e) => showTip(typeof html === 'function' ? html() : html, e.clientX, e.clientY));
  el.addEventListener('mouseleave', hideTip);
  return el;
}

// ---- scales ---------------------------------------------------------------------

function niceStep(range, count) {
  const raw = range / Math.max(1, count);
  const mag = 10 ** Math.floor(Math.log10(raw || 1));
  const n = raw / mag;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * mag;
}

export function niceTicks(min, max, count = 4) {
  if (min === max) { max = min + 1; }
  const step = niceStep(max - min, count);
  const lo = Math.floor(min / step) * step, hi = Math.ceil(max / step) * step;
  const out = [];
  for (let v = lo; v <= hi + step / 2; v += step) out.push(+v.toPrecision(12));
  return out;
}

// ticks for byte values land on whole KB/MB/GB steps
function axisTicks(min, max, count, fmt) {
  if (fmt !== fmtBytes) return niceTicks(min, max, count);
  const k = max > 0 ? Math.floor(Math.log(max) / Math.log(1024)) : 0;
  const u = 1024 ** Math.max(0, k);
  return niceTicks(min / u, max / u, count).map((v) => v * u);
}

const TIME_STEPS = [1e3, 2e3, 5e3, 10e3, 15e3, 30e3, 60e3, 120e3, 300e3, 600e3, 900e3, 1800e3, 3600e3, 7200e3, 10800e3, 21600e3, 43200e3, 86400e3, 172800e3, 604800e3];
function timeTicks(t0, t1, count) {
  const span = t1 - t0;
  const step = TIME_STEPS.find((x) => span / x <= count) || TIME_STEPS.at(-1);
  const tz = new Date().getTimezoneOffset() * 60000;
  const out = [];
  for (let t = Math.ceil((t0 - tz) / step) * step + tz; t <= t1; t += step) out.push(t);
  return out;
}

// ---- responsive wrapper -------------------------------------------------------------

function responsive(cls, draw, height) {
  const box = h('div', { class: 'chart ' + (cls || ''), style: { height: height + 'px' } });
  let lastW = 0;
  const ro = new ResizeObserver((entries) => {
    const w = Math.floor(entries[0].contentRect.width);
    if (w > 0 && w !== lastW) { lastW = w; requestAnimationFrame(() => { clear(box); draw(box, lastW, height); }); }
  });
  ro.observe(box);
  box.redraw = () => { if (lastW) { clear(box); draw(box, lastW, height); } };
  return box;
}

// ---- line / area chart ----------------------------------------------------------------

// lineChart({series:[{name, color, points:[[tMs, v]], area, dash}], height,
//   yFormat, yMin, yMax, stacked, xDomain:[t0,t1], legend, markers:[{t, label, color}]})
export function lineChart(opts) {
  const height = opts.height || 180;
  const yFmt = opts.yFormat || fmtNum;
  const wrap = h('div', { class: 'chart-wrap' });
  if (opts.legend !== false && opts.series.length > 1) {
    wrap.append(h('div', { class: 'legend' }, opts.series.map((sr) => h('span', { class: 'legend-item' },
      h('i', { style: { background: sr.color } }), sr.name))));
  }
  const series = opts.series.map((sr) => ({ ...sr, points: sr.points.filter((p) => p[1] != null && !Number.isNaN(p[1])).sort((a, b) => a[0] - b[0]) }));
  // stacked: cumulative values on a common x grid (assumes same timestamps)
  if (opts.stacked) {
    const acc = new Map();
    for (const sr of series) {
      sr.base = sr.points.map((p) => acc.get(p[0]) || 0);
      sr.points = sr.points.map((p, i) => { const v = sr.base[i] + p[1]; acc.set(p[0], v); return [p[0], v, p[1]]; });
    }
  }
  const all = series.flatMap((sr) => sr.points);
  if (!all.length) { wrap.append(h('div', { class: 'chart-empty', style: { height: height + 'px' } }, opts.empty || 'No data yet')); return wrap; }
  const t0 = opts.xDomain ? opts.xDomain[0] : Math.min(...all.map((p) => p[0]));
  const t1 = opts.xDomain ? opts.xDomain[1] : Math.max(...all.map((p) => p[0]));
  let yMin = opts.yMin ?? Math.min(0, ...all.map((p) => p[1]));
  let yMax = opts.yMax ?? Math.max(...all.map((p) => p[1]));
  if (yMax === yMin) yMax = yMin + 1;
  const yt = axisTicks(yMin, yMax, 4, yFmt);
  yMin = opts.yMin ?? yt[0]; yMax = Math.max(yt.at(-1), yMax);

  wrap.append(responsive('line', (box, W, H) => {
    const ml = Math.max(36, ...yt.map((v) => yFmt(v).length * 6.4 + 10)), mr = 10, mt = 8, mb = 22;
    const iw = W - ml - mr, ih = H - mt - mb;
    const x = (t) => ml + (t1 === t0 ? iw / 2 : ((t - t0) / (t1 - t0)) * iw);
    const y = (v) => mt + ih - ((v - yMin) / (yMax - yMin)) * ih;
    const svg = s('svg', { width: W, height: H, class: 'chart-svg' });
    const grid = s('g', { class: 'grid' });
    for (const v of yt) {
      grid.append(s('line', { x1: ml, x2: W - mr, y1: y(v), y2: y(v) }));
      grid.append(s('text', { x: ml - 6, y: y(v) + 3.5, 'text-anchor': 'end', class: 'axis-label' }, axisLabel(v, yFmt)));
    }
    const xt = timeTicks(t0, t1, Math.max(2, Math.floor(iw / 90)));
    for (const t of xt) grid.append(s('text', { x: x(t), y: H - 6, 'text-anchor': 'middle', class: 'axis-label' }, fmtClock(t, t1 - t0)));
    grid.append(s('line', { x1: ml, x2: W - mr, y1: mt + ih, y2: mt + ih, class: 'axis' }));
    svg.append(grid);
    for (const m of opts.markers || []) {
      if (m.t < t0 || m.t > t1) continue;
      const g = s('g', { class: 'marker' });
      g.append(s('line', { x1: x(m.t), x2: x(m.t), y1: mt, y2: mt + ih, style: { stroke: m.color || 'var(--text-muted)' } }));
      if (m.label) g.append(s('text', { x: x(m.t) + 4, y: mt + 10, class: 'marker-label', style: { fill: m.color || 'var(--text-muted)' } }, m.label));
      svg.append(g);
    }
    // draw back-to-front so the first series is on top
    for (const sr of [...series].reverse()) {
      if (!sr.points.length) continue;
      const d = sr.points.map((p, i) => `${i ? 'L' : 'M'}${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join('');
      if (sr.area || opts.stacked) {
        const base = opts.stacked ? sr.points.map((p, i) => [p[0], sr.base[i]]).reverse() : [[sr.points.at(-1)[0], Math.max(yMin, 0)], [sr.points[0][0], Math.max(yMin, 0)]];
        const ad = d + base.map((p) => `L${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join('') + 'Z';
        svg.append(s('path', { d: ad, class: 'area', style: { fill: sr.color } }));
      }
      svg.append(s('path', { d, class: 'line', style: { stroke: sr.color, strokeDasharray: sr.dash ? '4 3' : null } }));
      if (sr.points.length === 1) svg.append(s('circle', { cx: x(sr.points[0][0]), cy: y(sr.points[0][1]), r: 3, style: { fill: sr.color } }));
    }
    // hover
    const cross = s('line', { class: 'crosshair', y1: mt, y2: mt + ih, style: { display: 'none' } });
    const dots = s('g');
    svg.append(cross, dots);
    const hit = s('rect', { x: ml, y: mt, width: Math.max(0, iw), height: Math.max(0, ih), fill: 'transparent' });
    hit.addEventListener('mousemove', (e) => {
      const r = svg.getBoundingClientRect();
      const t = t0 + ((e.clientX - r.left - ml) / iw) * (t1 - t0);
      let best = null;
      for (const p of all) if (!best || Math.abs(p[0] - t) < Math.abs(best - t)) best = p[0];
      cross.setAttribute('x1', x(best)); cross.setAttribute('x2', x(best)); cross.style.display = '';
      clear(dots);
      const rows = [];
      for (const sr of series) {
        const p = nearest(sr.points, best);
        if (!p || Math.abs(p[0] - best) > (t1 - t0) / 40 + 1) continue;
        dots.append(s('circle', { cx: x(p[0]), cy: y(p[1]), r: 3.5, class: 'dot', style: { fill: sr.color } }));
        rows.push(`<div class="tt-row"><i style="background:${sr.color}"></i><span>${esc(sr.name)}</span><b>${esc(yFmt(opts.stacked ? p[2] : p[1]))}</b></div>`);
      }
      showTip(`<div class="tt-title">${esc(fmtTime(best, true))}</div>${rows.join('')}`, e.clientX, e.clientY);
    });
    hit.addEventListener('mouseleave', () => { cross.style.display = 'none'; clear(dots); hideTip(); });
    svg.append(hit);
    box.append(svg);
  }, height));
  return wrap;
}

function nearest(points, t) {
  let lo = 0, hi = points.length - 1;
  if (hi < 0) return null;
  while (lo < hi) { const m = (lo + hi) >> 1; if (points[m][0] < t) lo = m + 1; else hi = m; }
  const a = points[lo], b = points[lo - 1];
  return b && Math.abs(b[0] - t) < Math.abs(a[0] - t) ? b : a;
}

// ---- bar chart ---------------------------------------------------------------------------

// barChart({bars:[{label, value | stack:[{value, color, name}], color, tip, onClick, active}],
//   height, yFormat, xLabel(fn i -> string|null)})
export function barChart(opts) {
  const height = opts.height || 160;
  const yFmt = opts.yFormat || fmtNum;
  const bars = opts.bars;
  if (!bars.length) return h('div', { class: 'chart-empty', style: { height: height + 'px' } }, opts.empty || 'No data yet');
  const tot = (b) => (b.stack ? b.stack.reduce((a, x) => a + (x.value || 0), 0) : b.value || 0);
  const neg = (b) => (b.stack ? b.stack.reduce((a, x) => a + Math.min(0, x.neg || 0), 0) : 0);
  let yMax = Math.max(...bars.map(tot), 0);
  const yMinRaw = Math.min(0, ...bars.map(neg));
  const yt = axisTicks(yMinRaw, yMax || 1, 4, yFmt);
  const yMin = yt[0]; yMax = yt.at(-1);
  const wrap = h('div', { class: 'chart-wrap' });
  if (opts.legend) wrap.append(h('div', { class: 'legend' }, opts.legend.map((l) => h('span', { class: 'legend-item' }, h('i', { style: { background: l.color } }), l.name))));
  wrap.append(responsive('bars', (box, W, H) => {
    const ml = Math.max(36, ...yt.map((v) => yFmt(v).length * 6.4 + 10)), mr = 6, mt = 8, mb = opts.xLabel ? 22 : 8;
    const iw = W - ml - mr, ih = H - mt - mb;
    const y = (v) => mt + ih - ((v - yMin) / (yMax - yMin)) * ih;
    const svg = s('svg', { width: W, height: H, class: 'chart-svg' });
    const grid = s('g', { class: 'grid' });
    for (const v of yt) {
      grid.append(s('line', { x1: ml, x2: W - mr, y1: y(v), y2: y(v), class: v === 0 ? 'axis' : '' }));
      grid.append(s('text', { x: ml - 6, y: y(v) + 3.5, 'text-anchor': 'end', class: 'axis-label' }, axisLabel(v, yFmt)));
    }
    svg.append(grid);
    const slot = iw / bars.length;
    const bw = Math.max(2, Math.min(28, slot * 0.72));
    const every = Math.ceil(bars.length / Math.max(1, Math.floor(iw / 48)));
    bars.forEach((b, i) => {
      const cx = ml + slot * i + slot / 2;
      const g = s('g', { class: ['bar', b.onClick && 'clickable', b.active && 'active'] });
      let acc = 0, nacc = 0;
      const parts = b.stack || [{ value: b.value, color: b.color }];
      for (const p of parts) {
        if (p.neg) { const y0 = y(nacc), y1 = y(nacc + p.neg); g.append(s('rect', { x: cx - bw / 2, y: y0, width: bw, height: Math.max(0, y1 - y0), rx: 1.5, style: { fill: p.color } })); nacc += p.neg; continue; }
        const v = p.value || 0;
        if (!v) continue;
        const y0 = y(acc + v), y1 = y(acc);
        g.append(s('rect', { x: cx - bw / 2, y: y0, width: bw, height: Math.max(1, y1 - y0), rx: 1.5, style: { fill: p.color } }));
        acc += v;
      }
      g.append(s('rect', { x: ml + slot * i, y: mt, width: slot, height: ih, fill: 'transparent' }));
      if (b.tip) tip(g, b.tip);
      if (b.onClick) g.addEventListener('click', b.onClick);
      svg.append(g);
      const lbl = opts.xLabel && i % every === 0 ? opts.xLabel(i) : null;
      if (lbl != null) svg.append(s('text', { x: cx, y: H - 6, 'text-anchor': 'middle', class: 'axis-label' }, lbl));
    });
    box.append(svg);
  }, height));
  return wrap;
}

// ---- sparkline -------------------------------------------------------------------------------

// sparkline(values | [{v, color, tip}], {width, height, kind:'line'|'bar', color})
export function sparkline(values, o = {}) {
  const W = o.width || 120, H = o.height || 28;
  const pts = values.map((v) => (typeof v === 'object' && v ? v : { v }));
  const svg = s('svg', { width: W, height: H, class: 'spark', viewBox: `0 0 ${W} ${H}` });
  if (!pts.length) { svg.append(s('line', { x1: 0, x2: W, y1: H - 1, y2: H - 1, class: 'spark-empty' })); return svg; }
  const max = Math.max(...pts.map((p) => p.v || 0), 1);
  if (o.kind === 'bar') {
    const slot = W / Math.max(pts.length, o.slots || 0);
    const bw = Math.max(1.5, slot - 1.5);
    pts.forEach((p, i) => {
      const bh = Math.max(1.5, ((p.v || 0) / max) * (H - 2));
      const r = s('rect', { x: i * slot, y: H - bh, width: bw, height: bh, rx: 1, style: { fill: p.color || o.color || 'var(--accent)' } });
      if (p.tip) tip(r, p.tip);
      svg.append(r);
    });
    return svg;
  }
  const x = (i) => (pts.length === 1 ? W / 2 : (i / (pts.length - 1)) * (W - 2) + 1);
  const y = (v) => H - 2 - ((v || 0) / max) * (H - 4);
  const d = pts.map((p, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(p.v).toFixed(1)}`).join('');
  svg.append(s('path', { d: d + `L${x(pts.length - 1)},${H}L${x(0)},${H}Z`, class: 'spark-area', style: { fill: o.color || 'var(--accent)' } }));
  svg.append(s('path', { d, class: 'spark-line', style: { stroke: o.color || 'var(--accent)' } }));
  svg.append(s('circle', { cx: x(pts.length - 1), cy: y(pts.at(-1).v), r: 2, style: { fill: o.color || 'var(--accent)' } }));
  return svg;
}

// ---- meter (horizontal proportion bar) --------------------------------------------------------------

// meter([{value, color, name}], {height}) → stacked horizontal bar of the parts.
export function meter(parts, o = {}) {
  const total = parts.reduce((a, p) => a + (p.value || 0), 0);
  const el = h('div', { class: 'meter', style: { height: (o.height || 6) + 'px' } });
  if (!total) { el.classList.add('empty'); return el; }
  for (const p of parts) {
    if (!p.value) continue;
    const seg = h('span', { style: { width: (p.value / total) * 100 + '%', background: p.color } });
    if (p.name) tip(seg, `<b>${esc(p.name)}</b>: ${esc(fmtNum(p.value))} (${((p.value / total) * 100).toFixed(1)}%)`);
    el.append(seg);
  }
  return el;
}

// progress bar 0..1, with optional indeterminate stripes
export function progress(frac, o = {}) {
  const el = h('div', { class: ['progress', o.state && 'st-' + o.state, frac == null && 'indeterminate'] });
  el.append(h('span', { style: { width: frac == null ? '35%' : Math.max(2, Math.min(100, frac * 100)) + '%' } }));
  return el;
}

// series palette, read from CSS variables so both themes work
export const PALETTE = ['var(--series-1)', 'var(--series-2)', 'var(--series-3)', 'var(--series-4)', 'var(--series-5)', 'var(--series-6)', 'var(--series-7)', 'var(--series-8)'];
export const color = (i) => PALETTE[i % PALETTE.length];
