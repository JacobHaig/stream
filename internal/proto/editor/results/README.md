# Measured results for unit H1

These are the raw numbers behind
[plans/development/2026-12-11-workspace-editor.md](../../../../plans/development/2026-12-11-workspace-editor.md),
kept so a reviewer can re-run them and compare.

| File | Produced by | What it holds |
| --- | --- | --- |
| `bind-latency.json` | `go run ./internal/proto/editor/cmd/bindbench -runs 15 -json …` | the median, smallest and largest of 15 repetitions of `plan.Compile`, for a full pipeline and for a downstream subset, at several graph sizes and widths |
| `canvas-prototypes.json` | the three prototype pages with `?bench=1`, posted to `cmd/canvas` | first pass: per prototype, per graph size, the medians of five runs of build, drag, pan, single-node update and hit test, with frame intervals |
| `canvas-prototypes-second.json` | the same, hours later, each prototype in its own browser process | second pass. §13.1.1 of the design file says which numbers reproduced and which did not |
| `selftest.json` | the three prototype pages with `?selftest=1` | nine checks per prototype, driven through real pointer and input events: place, drag, connect, configure, the error on the field, the error on the node, undo |

Machine for both: Windows 11, 24 cores, Go 1.27.5 windows/amd64, Edge 158
(Chromium) at device pixel ratio 1 on a 164 Hz display. The machine was
shared with other work; §4.1 of the design file says what that is worth.
