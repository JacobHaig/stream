"""Alternating A/B runs of two bench report binaries.

usage: python3 -I bench/ab.py [--keep DIR] BASE_BIN HEAD_BIN RUNS [report flags...]

Build the two binaries from the two commits first, for example:

    git worktree add /tmp/base <base-commit>
    (cd /tmp/base && go build -o /tmp/report-base ./bench/cmd/report)
    go build -o /tmp/report-head ./bench/cmd/report
    python3 -I bench/ab.py /tmp/report-base /tmp/report-head 5

A step counts as faster or slower only when the ranges of the two sides do
not overlap and the medians differ by at least 10%.

Runs BASE, HEAD, BASE, HEAD ... RUNS times each, parses each Markdown table,
and prints per step: median and range of wall and CPU for each side, the
wall ratio, a verdict, and whether every run passed its checks. --keep saves
the full report of each run in DIR, and refuses to overwrite one.

It also prints the peak resident set of each process. One process runs every
step, so that figure belongs to the largest step and to the harness; use
bench/targets.py for the resident set of one step.

It exits with 1 when a run failed, a check failed, or a step that any run
reported is missing from another run: such a comparison says nothing.
"""
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile

UNITS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}


def ms(text):
    m = re.match(r"([\d.]+)\s*(ns|µs|us|ms|s)\b", text.strip())
    return float(m.group(1)) * UNITS[m.group(2)] if m else None


def measured(command):
    """Runs command; returns its exit code, standard output and peak RSS in MiB."""
    with tempfile.TemporaryFile() as out:
        process = subprocess.Popen(command, stdout=out, stderr=subprocess.DEVNULL)
        rss = None
        if hasattr(os, "wait4"):
            _, status, usage = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(status)
            # macOS counts bytes and Linux KiB.
            rss = usage.ru_maxrss / (1 << 20 if sys.platform == "darwin" else 1 << 10)
        process.wait()
        out.seek(0)
        # The report prints UTF-8 ("µs"); do not use the console code page.
        return process.returncode, out.read().decode("utf-8"), rss


def run(binary, flags, keep):
    code, text, rss = measured([binary, *flags])
    if keep:
        keep.write_text(text, encoding="utf-8")
    rows = {}
    for line in text.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) >= 9 and ms(cells[2]) is not None:
            rows[cells[0]] = {"wall": ms(cells[2]), "cpu": ms(cells[4].split()[0]), "heap": mib(cells[7])}
    checks_ok = code == 0 and "- [ ]" not in text and "- [x]" in text
    load = re.search(r"load average before: ([\d.]+)", text)
    return rows, checks_ok, float(load.group(1)) if load else None, rss


def mib(text):
    m = re.match(r"([\d.]+)\s*(KiB|MiB|GiB)", text.strip())
    return float(m.group(1)) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[m.group(2)] if m else None


def fmt(vals):
    return f"{statistics.median(vals):8.1f} [{min(vals):.1f}–{max(vals):.1f}]"


def main():
    # Step names hold "→"; a redirected stdout on Windows is not UTF-8.
    sys.stdout.reconfigure(encoding="utf-8")
    args, keep = sys.argv[1:], None
    if args[:1] == ["--keep"]:
        keep, args = pathlib.Path(args[1]), args[2:]
        keep.mkdir(parents=True, exist_ok=True)
    if len(args) < 3:
        sys.exit(__doc__)
    base, head, n, flags = args[0], args[1], int(args[2]), args[3:]
    res = {"base": [], "head": []}
    if keep and (found := [path.name for path in keep.glob("[0-9]*-*.md")]):
        sys.exit(f"{keep} already holds {', '.join(sorted(found))}; choose another DIR")
    for i in range(n):
        for side, binary in (("base", base), ("head", head)):
            res[side].append(run(binary, flags, keep and keep / f"{i + 1:02}-{side}.md"))
            print(f"run {i + 1} {side} done", file=sys.stderr)
    loads = [r[2] for s in res.values() for r in s if r[2] is not None]
    # Windows has no load average, so the report prints none there.
    load = f"load average {min(loads):.1f}–{max(loads):.1f}" if loads else "load average not available"
    print(f"runs per side: {n}, alternating; {load}")
    print(f"checks passed: base {sum(r[1] for r in res['base'])}/{n}, head {sum(r[1] for r in res['head'])}/{n}")
    print(f"{'step':58} {'base wall ms':>22} {'head wall ms':>22} {'ratio':>6}  {'base cpu':>8} {'head cpu':>8}  verdict")
    heaps = []
    # Every step of every run, in the order it was first seen: a step that only
    # the first run left out must not go unnoticed.
    steps = list(dict.fromkeys(step for s in res.values() for r in s for step in r[0]))
    complete = bool(steps)
    for step in steps:
        b = [r[0][step] for r in res["base"] if step in r[0]]
        h = [r[0][step] for r in res["head"] if step in r[0]]
        if len(b) < n or len(h) < n:
            print(f"{step[:58]:58} missing in {n - len(b)} base and {n - len(h)} head runs")
            complete = False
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
    if all(r[3] for s in res.values() for r in s):
        name = "peak resident set of the process (all steps), MiB"
        print(f"{name:58} {fmt([r[3] for r in res['base']]):>22} {fmt([r[3] for r in res['head']]):>22}")
    if not complete or not all(r[1] for s in res.values() for r in s):
        sys.exit(1)


main()
