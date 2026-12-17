"""Alternating trials of the four target steps, one process at a time.

usage: python3 -I bench/targets.py BASE_BIN HEAD_BIN RUNS OUT_DIR [--size small|full] [--rest SECONDS]

Build the binaries from the two commits, for example:

    git archive <base-commit> | tar -x -C /tmp/base
    cp -R bench/cmd/targets /tmp/base/bench/cmd/        # when the base has none
    (cd /tmp/base && go build -o /tmp/targets-base ./bench/cmd/targets)
    go build -o /tmp/targets-head ./bench/cmd/targets
    GOMAXPROCS=8 python3 -I bench/targets.py /tmp/targets-base /tmp/targets-head 5 /tmp/trials

A trial makes its own input in a new temporary folder under OUT_DIR, runs
every step of bench/cmd/targets in order, each in a process of its own,
checks the tables, and deletes that folder. Nothing else in OUT_DIR is
touched, and it refuses to start when OUT_DIR/trials.jsonl exists. The sides alternate: BASE, HEAD, BASE, HEAD ... Nothing runs at the
same time. GOMAXPROCS and GOMEMLIMIT are passed on and recorded; a Go memory
limit is a soft target, and the resident set shows what the process took.

For each step it prints the median and range over the runs of the time, the
peak heap and the peak resident set of the process, and how the head compares
with the target. The time of an incremental update in one run is the median
of its updates, as in the report. All input files and all tables must have
the same checksum in every trial. It exits with 1 when they differ, or when a
step did not print its measurement or the checksum of each of its tables.

OUT_DIR/trials.jsonl keeps every sample, with the load average and the
processor time other processes were using before each trial.
"""
import argparse
import hashlib
import json
import os
import pathlib
import statistics
import subprocess
import sys
import tempfile
import time

# The commands of a trial, in the order of the report's steps.
STEPS = [("make",), ("load",), ("sum",), ("cold",), ("warm",), ("schema",), ("recompute",), ("sum", "-edited"), ("cdc",), ("sumcdc",)]

# The tables each checking step must print.
MEDALLION = ["page_views_raw", "page_views", "views_per_page", "users", "views_per_country"]
TABLES = {"sum": MEDALLION, "sum -edited": MEDALLION, "sumcdc": ["users"]}

# step: (what it is, figure, unit, target at 1M rows). See track D of the roadmap.
TARGETS = {
    "load": ("full load, medallion", "wall", "ms", 600),
    "warm": ("update file, running engine", "wall", "ms", 25),
    "recompute": ("recompute by difference", "wall", "ms", 500),
    "cdc": ("AUTO CDC alone, peak heap", "heap", "MiB", 500),
}


def run(command):
    """Runs command alone; returns its standard output and peak RSS in MiB."""
    process = subprocess.Popen(command, stdout=subprocess.PIPE)
    text = process.stdout.read().decode("utf-8")
    _, status, usage = os.wait4(process.pid, 0)
    process.returncode = os.waitstatus_to_exitcode(status)
    if process.returncode != 0:
        sys.exit(f"{' '.join(command)} exited with {process.returncode}")
    # macOS counts bytes and Linux KiB.
    return text, usage.ru_maxrss / (1 << 20 if sys.platform == "darwin" else 1 << 10)


def checksum(folder):
    """One hash of the names and contents of every file under folder."""
    digest = hashlib.sha256()
    for path in sorted(folder.rglob("*")):
        if path.is_file():
            digest.update(str(path.relative_to(folder)).encode() + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()[:16]


def others():
    """The processor use of all other processes, in percent of one core."""
    text = subprocess.run(["ps", "-A", "-o", "pid=,%cpu="], capture_output=True, text=True).stdout
    pairs = (line.split() for line in text.splitlines())
    return round(sum(float(share) for pid, share in pairs if int(pid) != os.getpid()), 1)


def trial(binary, size, folder):
    """Runs every step once in the empty folder and returns what it measured."""
    out = {"load_average": os.getloadavg()[0], "other_cpu_percent": others(), "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "steps": {}, "sums": {}}
    for step in STEPS:
        text, rss = run([binary, "-size", size, "-dir", str(folder), "-do", *step])
        name = " ".join(step)
        if name in TARGETS:
            if not text.startswith("{"):
                sys.exit(f"{binary}: {name} printed no measurement")
            out["steps"][name] = json.loads(text) | {"peak_rss_mib": round(rss, 1)}
        elif name in TABLES:
            lines = text.splitlines()
            if [line.split(" ")[0] for line in lines] != TABLES[name] or any(len(line.split()) != 3 for line in lines):
                sys.exit(f"{binary}: {name} printed no checksum for one of {', '.join(TABLES[name])}")
            out["sums"][name] = lines
            out.setdefault("check_rss_mib", {})[name] = round(rss, 1)
    if not any((folder / "landing").rglob("*.json")):
        sys.exit(f"{binary}: make wrote no input")
    out["input"] = checksum(folder / "landing")
    return out


def text(values, digits=1):
    return f"{statistics.median(values):.{digits}f} [{min(values):.{digits}f}–{max(values):.{digits}f}]"


def verdict(base, head):
    """The rule of bench/ab.py: ranges apart and medians 10% or more apart."""
    ratio = statistics.median(base) / statistics.median(head)
    if max(head) < min(base) and ratio >= 1.1:
        return "lower"
    if min(head) > max(base) and ratio <= 1 / 1.1:
        return "higher"
    return "no measurable difference"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("base")
    parser.add_argument("head")
    parser.add_argument("runs", type=int)
    parser.add_argument("out", type=pathlib.Path)
    parser.add_argument("--size", choices=["small", "full"], default="full")
    parser.add_argument("--rest", type=float, default=0, help="seconds to wait between trials")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    trials = {"base": [], "head": []}
    samples = args.out / "trials.jsonl"
    if samples.exists():
        sys.exit(f"{samples} exists; choose another OUT_DIR")
    with samples.open("x") as log:
        for number in range(1, args.runs + 1):
            for side, binary in (("base", args.base), ("head", args.head)):
                if any(trials.values()):
                    time.sleep(args.rest)
                with tempfile.TemporaryDirectory(prefix="trial-", dir=args.out) as folder:
                    result = trial(binary, args.size, pathlib.Path(folder))
                trials[side].append(result)
                log.write(json.dumps({"side": side, "number": number, "gomaxprocs": os.environ.get("GOMAXPROCS", ""),
                                      "gomemlimit": os.environ.get("GOMEMLIMIT", "")} | result) + "\n")
                log.flush()
                print(f"trial {number} {side} done", file=sys.stderr)

    everything = trials["base"] + trials["head"]
    print(f"size {args.size}, {args.runs} trials a side, alternating; GOMAXPROCS={os.environ.get('GOMAXPROCS', 'default')}"
          f" GOMEMLIMIT={os.environ.get('GOMEMLIMIT', 'off')}")
    print(f"before a trial: load average {text([one['load_average'] for one in everything])},"
          f" other processes {text([one['other_cpu_percent'] for one in everything], 0)}% of one core")
    print()
    print("| Step | Figure | Base | Head | Head against base | Target | Head median |")
    print("| --- | --- | ---: | ---: | --- | ---: | --- |")
    for step, (name, judged, _, target) in TARGETS.items():
        figures = {
            "wall": ("Time, ms", lambda sample: statistics.median(sample["wall_ms"])),
            "heap": ("Peak heap, MiB", lambda sample: sample["peak_heap_mib"]),
            "rss": ("Peak resident set, MiB", lambda sample: sample["peak_rss_mib"]),
        }
        for key, (label, figure) in figures.items():
            base, head = ([figure(one["steps"][step]) for one in trials[side]] for side in ("base", "head"))
            goal, met = "", ""
            if key == judged and args.size == "full":
                goal, met = str(target), "met" if statistics.median(head) <= target else "missed"
            print(f"| {name} | {label} | {text(base)} | {text(head)} | {verdict(base, head)} | {goal} | {met} |")

    print()
    agree = True
    for label, values in [("input files", {one["input"] for one in everything})] + [
            (f"tables, {step}", {"; ".join(one["sums"][step]) for one in everything}) for step in everything[0]["sums"]]:
        print(f"- {label}: {'the same in all trials' if len(values) == 1 else 'DIFFERENT'}: {' | '.join(sorted(values))}")
        agree = agree and len(values) == 1
    if not agree:
        sys.exit(1)


main()
