package shapes

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

// Report is the whole matrix: what was run, what each shape did, and the
// fitted per-file, per-row and per-epoch costs.
type Report struct {
	Rows      int      `json:"rows"`
	Width     int      `json:"width"`
	Format    Format   `json:"format"`
	Store     Store    `json:"store"`
	Source    Source   `json:"source"`
	Seed      uint64   `json:"seed"`
	Procs     int      `json:"gomaxprocs"`
	ClockTick string   `json:"clock_tick"`
	Runs      int      `json:"runs_per_shape"`
	Results   []Result `json:"shapes"`
	Fit       Fit      `json:"fit"`
	// FitMeasured leaves out the shapes that were extrapolated. Their
	// time rises with every epoch, which three straight-line terms
	// cannot describe, so they drag the other shapes' costs with them.
	FitMeasured Fit `json:"fit_measured"`
	// Notes are the things a reader must know to believe the numbers.
	Notes []string `json:"notes,omitempty"`
}

// WriteJSON writes the report so that two commits can be compared.
func (r *Report) WriteJSON(w io.Writer) error {
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	return e.Encode(r)
}

// Median returns the result with the median wall time of a shape's runs.
// Every other figure of that run comes with it, so the row of the table
// is one real run and not a mix of several.
func Median(runs []Result) Result {
	s := slices.Clone(runs)
	slices.SortFunc(s, func(a, b Result) int { return int(a.Wall - b.Wall) })
	return s[len(s)/2]
}

// Spread returns the fastest and the slowest wall time of a shape's runs.
func Spread(runs []Result) (lo, hi time.Duration) {
	lo, hi = runs[0].Wall, runs[0].Wall
	for _, r := range runs[1:] {
		lo, hi = min(lo, r.Wall), max(hi, r.Wall)
	}
	return lo, hi
}

// stageOrder is the engine's own split, in the order it happens.
var stageOrder = [...]string{"plan", "read", "compute", "write", "checkpoint"}

// WriteTable prints the matrix for a person to read: one block for the
// headline figures, one for where the time went inside the file source,
// and one for memory.
func (r *Report) WriteTable(w io.Writer) {
	fmt.Fprintf(w, "shape matrix: %d rows, %d bytes a row, %s, store %s, source %s, seed %d, GOMAXPROCS %d\n",
		r.Rows, r.Width, r.Format, r.Store, r.Source, r.Seed, r.Procs)
	fmt.Fprintf(w, "%d run(s) a shape; the clock ticks every %s, so a figure that rests on few samples is coarse\n\n",
		r.Runs, r.ClockTick)

	fmt.Fprintf(w, "%-30s %8s %7s %8s %10s %10s %9s %8s\n",
		"shape", "files", "epochs", "rows", "wall ms", "rows/s", "cpu/wall", "gen ms")
	for _, s := range r.Results {
		fmt.Fprintf(w, "%-30s %8d %7d %8d %10.1f %10.0f %9s %8.1f%s\n",
			s.Name, s.Files, s.Shape.Epochs, s.Rows, ms(s.Wall), s.RowsPerSec(),
			cpuRatio(s), ms(s.GenWall), mark(s))
	}
	for _, s := range r.Results {
		if s.Extrapolated {
			fmt.Fprintf(w, "  %s: %d of its %d epochs really ran. Over them the first third took %.2f ms an\n"+
				"  epoch and the last third %.2f ms, so the cost rises with every epoch. The wall time above\n"+
				"  follows that rise; scaling the sample up flat would say %.0f ms, which is a lower bound.\n"+
				"  Every other figure on this row is scaled flat, so every other figure is a lower bound.\n",
				s.Name, s.SampleEpochs, s.Shape.Epochs, ms(s.EarlyPerEpoch), ms(s.LatePerEpoch), ms(s.FlatWall))
		}
	}

	fmt.Fprintf(w, "\nwhere the time goes\n")
	fmt.Fprintf(w, "the five engine steps are shares of the shape's wall time; a file source does most\n")
	fmt.Fprintf(w, "of its work in \"plan\", because that is where its Latest runs\n")
	fmt.Fprintf(w, "the four source columns are shares of the time the source itself accounted for,\n")
	fmt.Fprintf(w, "and \"of wall\" is that time over the wall time: above 1 means the work overlapped\n\n")
	fmt.Fprintf(w, "%-30s", "shape")
	for _, name := range stageOrder {
		fmt.Fprintf(w, " %9s", name)
	}
	fmt.Fprintf(w, " | %7s %7s %7s %7s %7s\n", "list", "fetch", "decode", "offset", "of wall")
	for _, s := range r.Results {
		fmt.Fprintf(w, "%-30s", s.Name)
		whole := denom(s)
		for _, name := range stageOrder {
			fmt.Fprintf(w, " %8.1f%%", 100*share(s.Stages[name], whole))
		}
		in := s.Inside
		sum := in.List + in.Fetch + in.Decode + in.Offset
		fmt.Fprintf(w, " | %6.1f%% %6.1f%% %6.1f%% %6.1f%% %7.2f\n",
			100*share(in.List, sum), 100*share(in.Fetch, sum),
			100*share(in.Decode, sum), 100*share(in.Offset, sum), ratio(sum, whole))
	}

	fmt.Fprintf(w, "\nwork done and memory\n\n")
	fmt.Fprintf(w, "%-30s %12s %11s %9s %9s %10s %9s %10s %10s\n",
		"shape", "listed", "offset MiB", "B/row", "obj/row", "B/file", "obj/file", "peak heap", "peak disk")
	for _, s := range r.Results {
		fmt.Fprintf(w, "%-30s %12d %11.1f %9s %9s %10s %9s %10s %10s\n",
			s.Name, s.Inside.Listed, float64(s.Inside.Offsets)/(1<<20),
			per(s.AllocBytes, s.Rows), per(s.AllocObjects, s.Rows),
			per(s.AllocBytes, int64(s.Files)), per(s.AllocObjects, int64(s.Files)),
			mib(int64(s.PeakHeap)), mib(s.PeakDisk))
	}
	fmt.Fprintf(w, "\nchecksums of the table each shape built; they must not change with GOMAXPROCS\n")
	for _, s := range r.Results {
		fmt.Fprintf(w, "%-30s %016x\n", s.Name, s.Checksum)
	}

	if r.Fit.OK {
		fmt.Fprintf(w, "\nfitted cost  time = a*files + b*rows + c*epochs, over %d shapes\n", r.Fit.N)
		fmt.Fprintf(w, "  a  %10.2f us a file\n  b  %10.3f us a row\n  c  %10.2f us an epoch\n",
			r.Fit.PerFile, r.Fit.PerRow, r.Fit.PerEpoch)
		fmt.Fprintf(w, "  how well it holds: the middle shape is %.0f%% off, the worst (%s) is %.0f%% off; R2 %.3f\n",
			100*r.Fit.MedianOff, r.Fit.Worst, 100*r.Fit.WorstBy, r.Fit.R2)
		fmt.Fprintf(w, "\n%-30s %10s %10s %9s\n", "  shape", "measured", "fitted", "off by")
		for _, s := range r.Results {
			p := r.Fit.Predict(s)
			fmt.Fprintf(w, "  %-28s %10.1f %10.1f %8.0f%%\n", s.Name, ms(s.Wall), ms(p), 100*off(p, s.Wall))
		}
		if r.FitMeasured.OK && r.FitMeasured.N < r.Fit.N {
			f := r.FitMeasured
			fmt.Fprintf(w, "\n  over the %d shapes that really finished, leaving out the extrapolated ones:\n", f.N)
			fmt.Fprintf(w, "  a %10.2f us a file, b %10.3f us a row, c %10.2f us an epoch\n",
				f.PerFile, f.PerRow, f.PerEpoch)
			fmt.Fprintf(w, "  the middle shape is %.0f%% off, the worst (%s) is %.0f%% off\n",
				100*f.MedianOff, f.Worst, 100*f.WorstBy)
		}
	} else {
		fmt.Fprintf(w, "\nfitted cost  not computed: %d shapes do not tell the three costs apart\n", r.Fit.N)
	}
	for _, n := range r.Notes {
		fmt.Fprintf(w, "note  %s\n", n)
	}
}

// mark flags a row whose figures were not all measured.
func mark(s Result) string {
	if !s.Extrapolated {
		return ""
	}
	return fmt.Sprintf("  extrapolated from %d epochs", s.SampleEpochs)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// denom is the wall time a share of a shape is taken against. Every
// total of an extrapolated shape but its wall time is scaled flat, so
// its shares are taken against the flat wall time, not the one that
// follows the per-epoch growth.
func denom(s Result) time.Duration {
	if s.Extrapolated {
		return s.FlatWall
	}
	return s.Wall
}

func share(part, whole time.Duration) float64 {
	if whole <= 0 {
		return 0
	}
	return part.Seconds() / whole.Seconds()
}

func ratio(a, b time.Duration) float64 {
	if b <= 0 {
		return 0
	}
	return a.Seconds() / b.Seconds()
}

// off is how far a fitted time is from the measured one, as a fraction of
// the measured one.
func off(fitted, measured time.Duration) float64 {
	if measured <= 0 {
		return 0
	}
	return (fitted.Seconds() - measured.Seconds()) / measured.Seconds()
}

// cpuClockTick is how coarsely this platform reports process CPU time.
// Windows updates it on the scheduler's clock, about every 15.6 ms, so a
// ratio over a run shorter than cpuFloor is meaningless.
const cpuFloor = 200 * time.Millisecond

// cpuRatio is the average number of busy cores, or "-" for a run too
// short for the CPU clock to resolve.
func cpuRatio(s Result) string {
	if s.Wall < cpuFloor || s.Extrapolated {
		// An extrapolated shape has a CPU time scaled flat and a wall
		// time that follows the growth: their ratio means nothing.
		return "-"
	}
	return fmt.Sprintf("%.2f", ratio(s.CPU, s.Wall))
}

func per(total uint64, n int64) string {
	if n <= 0 || total == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", float64(total)/float64(n))
}

func mib(b int64) string {
	if b == 0 {
		return "0"
	}
	return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20))
}

// part is one of the four things the file source does, with its time.
type part struct {
	name string
	d    time.Duration
}

// Limiter names, for one shape, the part of the run that took the most
// time, and says what it is. It is a first read, not a verdict: a shape
// whose wall time is close to its control is measuring the harness.
func (s Result) Limiter() string {
	harness := ""
	if g := share(s.GenWall, s.Wall); g >= 0.25 && !s.Extrapolated {
		harness = fmt.Sprintf("; but one pass over the input with no engine is %.0f%% of this, "+
			"so much of it is this package making the rows", 100*g)
	}
	parts := []part{
		{"listing the folder", s.Inside.List},
		{"fetching file bytes", s.Inside.Fetch},
		{"decoding rows", s.Inside.Decode},
		{"encoding and decoding the offset", s.Inside.Offset},
	}
	slices.SortFunc(parts, func(a, b part) int { return int(b.d - a.d) })
	var engine string
	var most time.Duration
	for _, name := range stageOrder {
		if s.Stages[name] > most {
			engine, most = name, s.Stages[name]
		}
	}
	whole := denom(s)
	return fmt.Sprintf("%s (%.0f%% of wall); the engine's biggest step is %s (%.0f%%)%s",
		parts[0].name, 100*share(parts[0].d, whole), engine, 100*share(most, whole), harness)
}

// Limiters returns one line a shape naming where its time went.
func (r *Report) Limiters() string {
	var b strings.Builder
	for _, s := range r.Results {
		fmt.Fprintf(&b, "%-30s %s\n", s.Name, s.Limiter())
	}
	return b.String()
}
