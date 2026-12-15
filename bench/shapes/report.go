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
func (report *Report) WriteJSON(writer io.Writer) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

// Median returns the result with the median wall time of a shape's runs.
// Every other figure of that run comes with it, so the row of the table
// is one real run and not a mix of several.
func Median(runs []Result) Result {
	sorted := slices.Clone(runs)
	slices.SortFunc(sorted, func(first, second Result) int { return int(first.Wall - second.Wall) })
	return sorted[len(sorted)/2]
}

// Spread returns the fastest and the slowest wall time of a shape's runs.
func Spread(runs []Result) (fastest, slowest time.Duration) {
	fastest, slowest = runs[0].Wall, runs[0].Wall
	for _, run := range runs[1:] {
		fastest, slowest = min(fastest, run.Wall), max(slowest, run.Wall)
	}
	return fastest, slowest
}

// stageOrder is the engine's own split, in the order it happens.
var stageOrder = [...]string{"plan", "offset_log", "read", "compute", "audit", "write", "checkpoint"}

// WriteTable prints the matrix for a person to read: one block for the
// headline figures, one for where the time went inside the file source,
// and one for memory.
func (report *Report) WriteTable(writer io.Writer) {
	fmt.Fprintf(writer, "shape matrix: %d rows, %d bytes a row, %s, store %s, source %s, seed %d, GOMAXPROCS %d\n",
		report.Rows, report.Width, report.Format, report.Store, report.Source, report.Seed, report.Procs)
	fmt.Fprintf(writer, "%d run(s) a shape; the clock ticks every %s, so a figure that rests on few samples is coarse\n\n",
		report.Runs, report.ClockTick)

	fmt.Fprintf(writer, "%-30s %8s %7s %8s %10s %10s %9s %8s\n",
		"shape", "files", "epochs", "rows", "wall ms", "rows/s", "cpu/wall", "gen ms")
	for _, result := range report.Results {
		fmt.Fprintf(writer, "%-30s %8d %7d %8d %10.1f %10.0f %9s %8.1f%s\n",
			result.Name, result.Files, result.Shape.Epochs, result.Rows, ms(result.Wall), result.RowsPerSec(),
			cpuRatio(result), ms(result.GenWall), mark(result))
	}
	for _, result := range report.Results {
		if result.Extrapolated {
			fmt.Fprintf(writer, "  %s: %d of its %d epochs really ran. Over them the first third took %.2f ms an\n"+
				"  epoch and the last third %.2f ms, so the cost rises with every epoch. The wall time above\n"+
				"  follows that rise; scaling the sample up flat would say %.0f ms, which is a lower bound.\n"+
				"  Every other figure on this row is scaled flat, so every other figure is a lower bound.\n",
				result.Name, result.SampleEpochs, result.Shape.Epochs, ms(result.EarlyPerEpoch), ms(result.LatePerEpoch), ms(result.FlatWall))
		}
	}

	fmt.Fprintf(writer, "\nwhere the time goes\n")
	fmt.Fprintf(writer, "the five engine steps are shares of the shape's wall time; a file source does most\n")
	fmt.Fprintf(writer, "of its work in \"plan\", because that is where its Latest runs\n")
	fmt.Fprintf(writer, "the four source columns are shares of the time the source itself accounted for,\n")
	fmt.Fprintf(writer, "and \"of wall\" is that time over the wall time: above 1 means the work overlapped\n\n")
	fmt.Fprintf(writer, "%-30s", "shape")
	for _, name := range stageOrder {
		fmt.Fprintf(writer, " %9s", name)
	}
	fmt.Fprintf(writer, " | %7s %7s %7s %7s %7s\n", "list", "fetch", "decode", "offset", "of wall")
	for _, result := range report.Results {
		fmt.Fprintf(writer, "%-30s", result.Name)
		whole := denom(result)
		for _, name := range stageOrder {
			fmt.Fprintf(writer, " %8.1f%%", 100*share(result.Stages[name], whole))
		}
		split := result.Inside
		sum := split.List + split.Fetch + split.Decode + split.Offset
		fmt.Fprintf(writer, " | %6.1f%% %6.1f%% %6.1f%% %6.1f%% %7.2f\n",
			100*share(split.List, sum), 100*share(split.Fetch, sum),
			100*share(split.Decode, sum), 100*share(split.Offset, sum), ratio(sum, whole))
	}

	fmt.Fprintf(writer, "\nwork done and memory\n\n")
	fmt.Fprintf(writer, "%-30s %12s %11s %9s %9s %10s %9s %10s %10s\n",
		"shape", "listed", "offset MiB", "B/row", "obj/row", "B/file", "obj/file", "peak heap", "peak disk")
	for _, result := range report.Results {
		fmt.Fprintf(writer, "%-30s %12d %11.1f %9s %9s %10s %9s %10s %10s\n",
			result.Name, result.Inside.Listed, float64(result.Inside.Offsets)/(1<<20),
			per(result.AllocBytes, result.Rows), per(result.AllocObjects, result.Rows),
			per(result.AllocBytes, int64(result.Files)), per(result.AllocObjects, int64(result.Files)),
			mib(int64(result.PeakHeap)), mib(result.PeakDisk))
	}
	fmt.Fprintf(writer, "\nchecksums of the table each shape built; they must not change with GOMAXPROCS\n")
	for _, result := range report.Results {
		fmt.Fprintf(writer, "%-30s %016x\n", result.Name, result.Checksum)
	}

	if report.Fit.Solved {
		fmt.Fprintf(writer, "\nfitted cost  time = a*files + b*rows + c*epochs, over %d shapes\n", report.Fit.ShapeCount)
		fmt.Fprintf(writer, "  a  %10.2f us a file\n  b  %10.3f us a row\n  c  %10.2f us an epoch\n",
			report.Fit.PerFile, report.Fit.PerRow, report.Fit.PerEpoch)
		fmt.Fprintf(writer, "  how well it holds: the middle shape is %.0f%% off, the worst (%s) is %.0f%% off; R2 %.3f\n",
			100*report.Fit.MedianOff, report.Fit.Worst, 100*report.Fit.WorstBy, report.Fit.RSquared)
		fmt.Fprintf(writer, "\n%-30s %10s %10s %9s\n", "  shape", "measured", "fitted", "off by")
		for _, result := range report.Results {
			predicted := report.Fit.Predict(result)
			fmt.Fprintf(writer, "  %-28s %10.1f %10.1f %8.0f%%\n", result.Name, ms(result.Wall), ms(predicted), 100*off(predicted, result.Wall))
		}
		if report.FitMeasured.Solved && report.FitMeasured.ShapeCount < report.Fit.ShapeCount {
			fitMeasured := report.FitMeasured
			fmt.Fprintf(writer, "\n  over the %d shapes that really finished, leaving out the extrapolated ones:\n", fitMeasured.ShapeCount)
			fmt.Fprintf(writer, "  a %10.2f us a file, b %10.3f us a row, c %10.2f us an epoch\n",
				fitMeasured.PerFile, fitMeasured.PerRow, fitMeasured.PerEpoch)
			fmt.Fprintf(writer, "  the middle shape is %.0f%% off, the worst (%s) is %.0f%% off\n",
				100*fitMeasured.MedianOff, fitMeasured.Worst, 100*fitMeasured.WorstBy)
		}
	} else {
		fmt.Fprintf(writer, "\nfitted cost  not computed: %d shapes do not tell the three costs apart\n", report.Fit.ShapeCount)
	}
	for _, note := range report.Notes {
		fmt.Fprintf(writer, "note  %s\n", note)
	}
}

// mark flags a row whose figures were not all measured.
func mark(result Result) string {
	if !result.Extrapolated {
		return ""
	}
	return fmt.Sprintf("  extrapolated from %d epochs", result.SampleEpochs)
}

func ms(duration time.Duration) float64 { return float64(duration.Microseconds()) / 1000 }

// denom is the wall time a share of a shape is taken against. Every
// total of an extrapolated shape but its wall time is scaled flat, so
// its shares are taken against the flat wall time, not the one that
// follows the per-epoch growth.
func denom(result Result) time.Duration {
	if result.Extrapolated {
		return result.FlatWall
	}
	return result.Wall
}

func share(part, whole time.Duration) float64 {
	if whole <= 0 {
		return 0
	}
	return part.Seconds() / whole.Seconds()
}

func ratio(numerator, denominator time.Duration) float64 {
	if denominator <= 0 {
		return 0
	}
	return numerator.Seconds() / denominator.Seconds()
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
func cpuRatio(result Result) string {
	if result.Wall < cpuFloor || result.Extrapolated {
		// An extrapolated shape has a CPU time scaled flat and a wall
		// time that follows the growth: their ratio means nothing.
		return "-"
	}
	return fmt.Sprintf("%.2f", ratio(result.CPU, result.Wall))
}

func per(total uint64, units int64) string {
	if units <= 0 || total == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", float64(total)/float64(units))
}

func mib(size int64) string {
	if size == 0 {
		return "0"
	}
	return fmt.Sprintf("%.1f MiB", float64(size)/(1<<20))
}

// part is one of the four things the file source does, with its time.
type part struct {
	name  string
	spent time.Duration
}

// Limiter names, for one shape, the part of the run that took the most
// time, and says what it is. It is a first read, not a verdict: a shape
// whose wall time is close to its control is measuring the harness.
func (result Result) Limiter() string {
	harness := ""
	if controlShare := share(result.GenWall, result.Wall); controlShare >= 0.25 && !result.Extrapolated {
		harness = fmt.Sprintf("; but one pass over the input with no engine is %.0f%% of this, "+
			"so much of it is this package making the rows", 100*controlShare)
	}
	parts := []part{
		{"listing the folder", result.Inside.List},
		{"fetching file bytes", result.Inside.Fetch},
		{"decoding rows", result.Inside.Decode},
		{"encoding and decoding the offset", result.Inside.Offset},
	}
	slices.SortFunc(parts, func(first, second part) int { return int(second.spent - first.spent) })
	var engine string
	var most time.Duration
	for _, name := range stageOrder {
		if result.Stages[name] > most {
			engine, most = name, result.Stages[name]
		}
	}
	whole := denom(result)
	return fmt.Sprintf("%s (%.0f%% of wall); the engine's biggest step is %s (%.0f%%)%s",
		parts[0].name, 100*share(parts[0].spent, whole), engine, 100*share(most, whole), harness)
}

// Limiters returns one line a shape naming where its time went.
func (report *Report) Limiters() string {
	var builder strings.Builder
	for _, result := range report.Results {
		fmt.Fprintf(&builder, "%-30s %s\n", result.Name, result.Limiter())
	}
	return builder.String()
}
