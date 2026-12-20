package cli

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// summary prints a compact report of a run from the engine's events: per
// update, the rows each table added and removed, expectation drops,
// schema changes, recompute decisions and waiting reasons.
type summary struct {
	env     *Env
	verbose bool

	mu      sync.Mutex
	updates map[string]int    // pipeline -> updates committed in this run
	waiting map[string]string // pipeline -> last waiting reason printed
	failed  map[string]bool   // pipeline -> a failed epoch was printed
	width   int               // width of the pipeline column
	// failures are the failed epochs, for the failure view at the end.
	failures []engine.Event
	// gates are the tables with gates, as each update measured them, for
	// --fail-on.
	gates []engine.TableEvent
}

func newSummary(env *Env, verbose bool, pipelines []string) *summary {
	s := &summary{env: env, verbose: verbose, updates: map[string]int{}, waiting: map[string]string{}, failed: map[string]bool{}}
	for _, p := range pipelines {
		s.width = max(s.width, len(p))
	}
	return s
}

// line prints one line about a pipeline.
func (s *summary) line(ev engine.Event, format string, args ...any) {
	s.width = max(s.width, len(ev.Pipeline))
	ts := ev.Time.Local().Format("15:04:05")
	fmt.Fprintf(s.env.Stdout, "%s  %s  %s\n", s.env.style(ansiDim, ts),
		s.env.style(ansiCyan, fmt.Sprintf("%-*s", s.width, ev.Pipeline)), fmt.Sprintf(format, args...))
}

// detail prints an indented line under the last one.
func (s *summary) detail(format string, args ...any) {
	fmt.Fprintf(s.env.Stdout, "%s%s\n", strings.Repeat(" ", 12+s.width), fmt.Sprintf(format, args...))
}

// event prints one event. It is safe for concurrent use.
func (s *summary) event(ev engine.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	env := s.env
	switch ev.Type {
	case engine.EventRunStarted:
		if s.verbose {
			s.line(ev, "started (%s)", ev.Message)
		}
	case engine.EventRecovered:
		if s.verbose {
			s.line(ev, "recovered at epoch %d: %s", ev.Epoch, ev.Message)
		}
	case engine.EventFullRefresh:
		s.line(ev, "%s (%s): tables dropped, checkpoints reset", env.style(ansiYellow, "full refresh"), ev.Cause)
	case engine.EventTableDecision:
		switch ev.Decision {
		case engine.DecisionUnchanged, engine.DecisionNew:
			if s.verbose {
				s.line(ev, "%s: %s (%s)", ev.Table, ev.Decision, humanize(ev.Message))
			}
		case engine.DecisionBreaking:
			s.line(ev, "%s: %s: %s; run with --full-refresh %s", ev.Table, env.style(ansiRed, "breaking change"), humanize(ev.Message), ev.Table)
		default:
			s.line(ev, "%s: %s: %s", ev.Table, env.style(ansiYellow, decisionText(ev.Decision)), humanize(ev.Message))
		}
	case engine.EventSchemaChanged:
		what := ev.Table
		if what == "" {
			what = "source " + ev.Source
		}
		if ev.Message == "initial schema" || len(ev.Changes) == 0 {
			if s.verbose {
				s.line(ev, "%s: schema %s", what, ev.Schema)
			}
			return
		}
		for _, c := range ev.Changes {
			s.line(ev, "%s: %s", what, env.style(ansiYellow, humanize(c)))
		}
	case engine.EventWaiting:
		if strings.HasPrefix(ev.Message, "input is ready") {
			s.waiting[ev.Pipeline] = ""
			s.line(ev, "%s", ev.Message)
			return
		}
		s.waiting[ev.Pipeline] = ev.Message
		s.line(ev, "%s", env.style(ansiYellow, ev.Message))
	case engine.EventEpochCommitted:
		s.updates[ev.Pipeline]++
		s.keepGates(ev)
		s.update(ev)
	case engine.EventEpochSkipped:
		if s.verbose {
			s.line(ev, "no new data")
		}
	case engine.EventEpochRetry:
		s.line(ev, "%s epoch %d attempt %d failed, retrying: %s", env.style(ansiYellow, "retry:"), ev.Epoch, ev.Attempt, ev.Error)
	case engine.EventEpochFailed:
		s.failed[ev.Pipeline] = true
		s.failures = append(s.failures, ev)
		s.keepGates(ev)
		s.line(ev, "%s epoch %d: %s", env.style(ansiRed, "failed:"), ev.Epoch, ev.Error)
	case engine.EventGatePaused:
		s.line(ev, "%s %s", env.style(ansiYellow, "paused by a gate:"), ev.Message)
	case engine.EventBudgetWarned, engine.EventBudgetThrottled, engine.EventBudgetPaused:
		s.line(ev, "%s %s", env.style(ansiYellow, "budget:"), budgetText(ev))
	case engine.EventBudgetFailed:
		s.line(ev, "%s %s", env.style(ansiRed, "budget:"), budgetText(ev))
	case engine.EventRunCompleted:
		if ev.Message != "" && ev.Message != s.waiting[ev.Pipeline] {
			s.line(ev, "%s", env.style(ansiYellow, ev.Message))
		}
	case engine.EventRunStopped:
		s.line(ev, "stopped")
	case engine.EventRunFailed:
		if s.failed[ev.Pipeline] {
			return // the failed epoch was printed
		}
		s.line(ev, "%s %s", env.style(ansiRed, "failed:"), ev.Error)
	}
}

// update prints one committed update: a header and a line per table that
// changed or dropped rows.
func (s *summary) update(ev engine.Event) {
	env := s.env
	head := fmt.Sprintf("update %d", ev.Epoch)
	if ev.Cause != "" {
		head += " (" + ev.Cause + ")"
	}
	g := grid{right: []bool{false, true, true, false}, full: true}
	var added, removed int64
	for _, t := range ev.Tables {
		var notes []string
		for _, x := range t.Expectations {
			if x.Failed == 0 {
				continue
			}
			verb := "failed"
			switch x.Policy {
			case "drop":
				verb = "dropped"
			case "warn":
				verb = "warned"
			}
			notes = append(notes, fmt.Sprintf("%s %s (%s)", verb, plural(x.Failed, "row", "rows"), x.Name))
		}
		notes = append(notes, gateNotes(t.Gates)...)
		if t.Recomputed {
			notes = append(notes, fmt.Sprintf("recomputed: %s, wrote only the difference", plural(int64(t.RowsComputed), "row", "rows")))
		}
		if t.Added == 0 && t.Removed == 0 && len(notes) == 0 {
			continue
		}
		added += t.Added
		removed += t.Removed
		minus := ""
		if t.Removed > 0 {
			minus = fmt.Sprintf("-%d", t.Removed)
		}
		g.add(t.Name, fmt.Sprintf("+%d", t.Added), minus, strings.Join(notes, "; "))
	}
	if len(g.rows) == 0 {
		s.line(ev, "%s  %s  no changes", env.style(ansiBold, head), ms(ev.DurationMS))
		return
	}
	s.line(ev, "%s  %s  +%d -%d rows", env.style(ansiBold, head), ms(ev.DurationMS), added, removed)
	g.write(env.Stdout, env, strings.Repeat(" ", 12+s.width))
}

// final prints where each pipeline ended up.
func (s *summary) final(st []engine.Status, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	env := s.env
	fmt.Fprintf(env.Stdout, "\n%s after %s\n", env.style(ansiBold, "summary"), d.Round(time.Millisecond))
	g := grid{full: true}
	g.header = []string{"pipeline", "state", "updates", "table", "changes", "note"}
	g.right = []bool{false, false, true, false, true, false}
	for _, p := range st {
		first := true
		for _, t := range p.Tables {
			name, stateCell, ups := "", "", ""
			if first {
				name, stateCell, ups = p.Pipeline, string(p.State), fmt.Sprint(s.updates[p.Pipeline])
				first = false
			}
			var notes []string
			if t.Decision != "" && t.Decision != engine.DecisionUnchanged && t.Decision != engine.DecisionNew {
				notes = append(notes, decisionText(t.Decision))
			}
			for _, x := range t.Expectations {
				if x.Failed > 0 {
					notes = append(notes, fmt.Sprintf("%s: %d failed", x.Name, x.Failed))
				}
			}
			g.add(name, stateCell, ups, t.Name, fmt.Sprint(t.Rows), strings.Join(notes, "; "))
		}
		if first {
			g.add(p.Pipeline, string(p.State), fmt.Sprint(s.updates[p.Pipeline]), "", "", "")
		}
	}
	g.write(env.Stdout, env, "  ")
	for _, p := range st {
		if p.Waiting != "" {
			fmt.Fprintf(env.Stdout, "  %s %s\n", env.style(ansiYellow, p.Pipeline+":"), p.Waiting)
		}
	}
}

// keepGates keeps the gates of an event's tables, for --fail-on.
func (report *summary) keepGates(event engine.Event) {
	for _, measured := range event.Tables {
		if len(measured.Gates) > 0 {
			report.gates = append(report.gates, measured)
		}
	}
}

// failuresAndGates returns the failed epochs and the measured gates of the
// run so far.
func (report *summary) failuresAndGates() ([]engine.Event, []engine.TableEvent) {
	report.mu.Lock()
	defer report.mu.Unlock()
	return slices.Clone(report.failures), slices.Clone(report.gates)
}

// gateNotes says which gates of a table reached a level, or could not be
// measured: "gate amounts: warn, 3 of 100 failing".
func gateNotes(gates []engine.GateEvent) []string {
	var notes []string
	for _, gate := range gates {
		switch {
		case gate.Error != "":
			notes = append(notes, fmt.Sprintf("gate %s: not measured", gate.Name))
		case gate.Severity != "":
			note := fmt.Sprintf("gate %s: %s", gate.Name, gate.Severity)
			if gate.Units > 1 {
				note += fmt.Sprintf(", %d of %d failing", gate.Failing, gate.Units)
			}
			if gate.Quarantined > 0 {
				note += fmt.Sprintf(", %s quarantined", plural(gate.Quarantined, "row", "rows"))
			}
			notes = append(notes, note)
		}
	}
	return notes
}

// budgetText says what a limit measured and what happens next.
func budgetText(event engine.Event) string {
	switch event.Type {
	case engine.EventBudgetThrottled:
		return event.Message + "; the next updates read less"
	case engine.EventBudgetPaused:
		return event.Message + "; paused, so nothing more runs"
	case engine.EventBudgetFailed:
		return event.Message + "; failed, so nothing more runs"
	}
	return event.Message
}

func decisionText(d engine.Decision) string {
	switch d {
	case engine.DecisionSchemaGrew:
		return "schema grew"
	case engine.DecisionRecompute:
		return "recompute"
	case engine.DecisionNewDataOnly:
		return "new data only"
	case engine.DecisionBreaking:
		return "breaking change"
	}
	return string(d)
}

func ms(n int64) string {
	if n < 1000 {
		return fmt.Sprintf("%dms", n)
	}
	return (time.Duration(n) * time.Millisecond).Round(10 * time.Millisecond).String()
}

// Patterns of row.Change texts, rewritten for people.
var (
	reAdd    = regexp.MustCompile(`\w+: add column "([^"]+)" (\w+) at \d+`)
	reWiden  = regexp.MustCompile(`\w+: widen column "([^"]+)" (\w+) -> (\w+)`)
	reRetype = regexp.MustCompile(`\w+: change column type "([^"]+)" (\w+) -> (\w+)`)
	reRename = regexp.MustCompile(`\w+: rename column "([^"]+)" to "([^"]+)" at \d+`)
	reDrop   = regexp.MustCompile(`\w+: drop column "([^"]+)" at \d+`)
)

// humanize rewrites schema change texts such as `append: add column "seq"
// int at 3` as "column seq added (int)".
func humanize(s string) string {
	s = reAdd.ReplaceAllString(s, "column $1 added ($2)")
	s = reWiden.ReplaceAllString(s, "column $1 widened from $2 to $3")
	s = reRetype.ReplaceAllString(s, "column $1 changed type from $2 to $3")
	s = reRename.ReplaceAllString(s, "column $1 renamed to $2")
	s = reDrop.ReplaceAllString(s, "column $1 dropped")
	return s
}
