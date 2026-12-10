"""Alternating A/B runs of two bench report binaries.

usage: python3 -I bench/ab.py BASE_BIN HEAD_BIN RUNS [report flags...]

Build the two binaries from the two commits first, for example:

    git worktree add /tmp/base <base-commit>
    (cd /tmp/base && go build -o /tmp/report-base ./bench/cmd/report)
    go build -o /tmp/report-head ./bench/cmd/report
    python3 -I bench/ab.py /tmp/report-base /tmp/report-head 5

A step counts as faster or slower only when the ranges of the two sides do
not overlap and the medians differ by at least 10%.

Runs BASE, HEAD, BASE, HEAD ... RUNS times each, parses each Markdown table,
and prints per step: median and range of wall and CPU for each side, the
wall ratio, a verdict, and whether every run passed its checks.
"""
import re
import statistics
import subprocess
import sys

UNITS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}


def ms(text):
    m = re.match(r"([\d.]+)\s*(ns|µs|us|ms|s)\b", text.strip())
    return float(m.group(1)) * UNITS[m.group(2)] if m else None


def run(binary, flags):
    # The report prints UTF-8 ("µs"); do not use the console code page.
    p = subprocess.run([binary, *flags], capture_output=True, text=True, encoding="utf-8")
    rows = {}
    for line in p.stdout.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) >= 9 and ms(cells[2]) is not None:
            rows[cells[0]] = {"wall": ms(cells[2]), "cpu": ms(cells[4].split()[0]), "heap": mib(cells[7])}
    checks_ok = p.returncode == 0 and "- [ ]" not in p.stdout
    load = re.search(r"load average before: ([\d.]+)", p.stdout)
    return rows, checks_ok, float(load.group(1)) if load else None


def mib(text):
    m = re.match(r"([\d.]+)\s*(KiB|MiB|GiB)", text.strip())
    return float(m.group(1)) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[m.group(2)] if m else None


def fmt(vals):
    return f"{statistics.median(vals):8.1f} [{min(vals):.1f}–{max(vals):.1f}]"


def main():
    # Step names hold "→"; a redirected stdout on Windows is not UTF-8.
    sys.stdout.reconfigure(encoding="utf-8")
    base, head, n, flags = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:]
    res = {"base": [], "head": []}
    for i in range(n):
        for side, binary in (("base", base), ("head", head)):
            res[side].append(run(binary, flags))
            print(f"run {i + 1} {side} done", file=sys.stderr)
    loads = [r[2] for s in res.values() for r in s if r[2] is not None]
    # Windows has no load average, so the report prints none there.
    load = f"load average {min(loads):.1f}–{max(loads):.1f}" if loads else "load average not available"
    print(f"runs per side: {n}, alternating; {load}")
    print(f"checks passed: base {sum(r[1] for r in res['base'])}/{n}, head {sum(r[1] for r in res['head'])}/{n}")
    print(f"{'step':58} {'base wall ms':>22} {'head wall ms':>22} {'ratio':>6}  {'base cpu':>8} {'head cpu':>8}  verdict")
    heaps = []
    for step in res["base"][0][0]:
        b = [r[0][step] for r in res["base"] if step in r[0]]
        h = [r[0][step] for r in res["head"] if step in r[0]]
        if not b or not h:
            print(f"{step[:58]:58} missing on one side")
            continue
        bw, hw = [x["wall"] for x in b], [x["wall"] for x in h]
        bc, hc = statistics.median(x["cpu"] for x in b), statistics.median(x["cpu"] for x in h)
        ratio = statistics.median(bw) / statistics.median(hw)
        # An A/A run of the same binary showed non-overlapping ranges at 1.0×
        # with 2 runs, so a verdict also needs a gap of at least 10%.
        if max(hw) < min(bw) and ratio >= 1.1:
            verdict = "faster"
        elif min(hw) > max(bw) and ratio <= 1 / 1.1:
            verdict = "slower"
        else:
            verdict = "no measurable difference (ranges overlap)"
        print(f"{step[:58]:58} {fmt(bw):>22} {fmt(hw):>22} {ratio:5.1f}×  {bc:8.1f} {hc:8.1f}  {verdict}")
        bh, hh = [x["heap"] for x in b if x["heap"]], [x["heap"] for x in h if x["heap"]]
        if bh and hh:
            heaps.append(f"{step[:58]:58} {fmt(bh):>22} {fmt(hh):>22}")
    print()
    print(f"{'peak heap, MiB':58} {'base':>22} {'head':>22}")
    for line in heaps:
        print(line)
    for step in res["head"][0][0]:
        if step not in res["base"][0][0]:
            hw = [r[0][step]["wall"] for r in res["head"] if step in r[0]]
            print(f"{step[:58]:58} {'(new step)':>22} {fmt(hw):>22}")


main()
