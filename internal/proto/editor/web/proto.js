// The entry point every prototype page shares. It picks the renderer from
// the page's data-renderer attribute, starts the shell, and runs the
// benchmark when the URL says to.

import { startApp } from './app.js';
import { runBenchmark, postResults } from './bench.js';
import { runSelfTest } from './selftest.js';
import { svgRenderer } from './render-svg.js';
import { domRenderer } from './render-dom.js';
import { canvasRenderer } from './render-canvas.js';

const RENDERERS = { svg: svgRenderer, dom: domRenderer, canvas: canvasRenderer };

const params = new URLSearchParams(location.search);
const which = document.body.dataset.renderer;
const renderer = RENDERERS[which]();
const state = startApp(renderer, { nodes: Number(params.get('nodes')) || 24 });

document.getElementById('bench-btn').addEventListener('click', () => runNow());

document.getElementById('selftest-btn').addEventListener('click', () => selfTestNow());

if (params.get('bench')) runNow();
if (params.get('selftest')) selfTestNow();

async function selfTestNow() {
  const output = document.getElementById('bench-output');
  let report;
  try {
    report = await runSelfTest(renderer, state);
  } catch (error) {
    report = { prototype: renderer.name, selftest: [{ name: 'self-test ran', passed: false, detail: String(error && error.stack || error) }], passed: false };
  }
  output.textContent = report.selftest.map(formatCheck).join(String.fromCharCode(10));
  state.updateStatus();
  await postResults(report);
  if (params.get('exit')) window.close();
}

async function runNow() {
  const output = document.getElementById('bench-output');
  output.textContent = 'running…';
  const report = await runBenchmark(renderer, state, {
    sizes: (params.get('sizes') || '300,1000,3000').split(',').map(Number),
    runs: Number(params.get('runs')) || 5,
    frames: Number(params.get('frames')) || 120,
  });
  output.textContent = JSON.stringify(report.bySize, null, 2);
  state.updateStatus();
  await postResults(report);
  if (params.get('exit')) window.close();
}

function formatCheck(entry) {
  return (entry.passed ? 'PASS ' : 'FAIL ') + entry.name + '  - ' + entry.detail;
}
