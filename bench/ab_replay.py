"""Alternating A/B runs of two replay binaries.

usage: python3 -I bench/ab_replay.py BASE_BIN HEAD_BIN RUNS [replay flags...]

Run it from the repository root, so the replays find their golden files.
Build the binaries as for ab.py, with ./bench/cmd/replay. For example:

    python3 -I bench/ab_replay.py /tmp/replay-base /tmp/replay-head 5 -size medium

Runs BASE, HEAD, BASE, HEAD ... RUNS times each and prints, per side, the
median and range of: the time in updates, rows per second, the median
batch, the peak heap, and the state written and peak lake size (which
should not change unless the change is about them). It also counts the runs
that passed and matched their golden file. The time in updates counts
faster or slower only when the ranges do not overlap and the medians
differ by at least 10%, as in ab.py.
"""
import re
import statistics
import subprocess
import sys

PATTERNS = {
    "updates s": (r"wall time .*?, ([\dhm.]+s) in updates", None),
    "rows/s": (r"in updates \((\d+) rows/s\)", None),
    "batch median ms": (r"per batch\s+median ([\d.]+) ms", None),
    "peak heap MiB": (r"heap\s+peak ([\d.]+) MiB", None),
    "state MiB": (r"state\s+([\d.]+) (MiB|GiB) written", None),
    "lake MiB": (r"lake\s+peak ([\d.]+) (MiB|GiB)", None),
}


def seconds(d):
    """Parses a Go duration such as 1m4.5s or 850ms."""
    total = 0.0
    for num, unit in re.findall(r"([\d.]+)(h|ms|m|s)", d):
        total += float(num) * {"h": 3600, "m": 60, "s": 1, "ms": 0.001}[unit]
    return total


def number(m):
    if m.group(1).endswith("s") and not m.group(1).replace(".", "").isdigit():
        return seconds(m.group(1))
    v = float(m.group(1))
    unit = m.group(2) if m.lastindex and m.lastindex >= 2 else ""
    if unit == "ms":
        v /= 1000
    if unit == "GiB":
        v *= 1024
    return v


def run(binary, flags):
    p = subprocess.run([binary, *flags], capture_output=True, text=True, encoding="utf-8")
    out = p.stdout
    vals = {}
    for name, (pat, _) in PATTERNS.items():
        m = re.search(pat, out)
        if m:
            vals[name] = number(m)
    ok = p.returncode == 0 and "\nPASS" in out and "golden: matches" in out
    return vals, ok


def fmt(v):
    return f"{statistics.median(v):10.1f} [{min(v):.1f}-{max(v):.1f}]"


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    base, head, n, flags = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:]
    res = {"base": [], "head": []}
    for i in range(n):
        for side, binary in (("base", base), ("head", head)):
            res[side].append(run(binary, flags))
            print(f"run {i + 1} {side} done", file=sys.stderr)
    print(f"runs per side: {n}, alternating; flags: {' '.join(flags)}")
    print(f"passed with golden match: base {sum(r[1] for r in res['base'])}/{n}, head {sum(r[1] for r in res['head'])}/{n}")
    print(f"{'metric':18} {'base':>28} {'head':>28}  ratio")
    for name in PATTERNS:
        b = [r[0][name] for r in res["base"] if name in r[0]]
        h = [r[0][name] for r in res["head"] if name in r[0]]
        if not b or not h:
            print(f"{name:18} missing")
            continue
        ratio = statistics.median(b) / statistics.median(h) if statistics.median(h) else float("nan")
        verdict = ""
        if name == "updates s":
            if max(h) < min(b) and ratio >= 1.1:
                verdict = "faster"
            elif min(h) > max(b) and ratio <= 1 / 1.1:
                verdict = "slower"
            else:
                verdict = "no measurable difference (ranges overlap)"
        print(f"{name:18} {fmt(b):>28} {fmt(h):>28}  {ratio:5.2f}x {verdict}")


main()
