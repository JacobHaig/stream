package schedule

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// Limits of the cron gap search: enough steps for a dense expression to
// show its longest gap, and enough span for a sparse one (monthly, yearly)
// to show two.
const (
	cronGapSteps = 2000
	cronGapSpan  = 800 * 24 * time.Hour
)

// WorstWait is the longest a trigger can leave input sitting unread before
// the pipeline looks for it, counting nothing but the schedule. forever is
// true for a trigger that may never look again on its own (manual, once),
// and for a cron that matches no time.
//
// It is what a freshness bound is checked against: a bound shorter than
// this wait cannot be met, however fast the pipeline runs. idle is the
// service's ContinuousIdle; 0 takes the default.
//
// The wait does not include how long an update takes, because that is not
// known before the pipeline has run. A bound therefore has to leave room
// for the run itself on top of this wait.
func (trigger Trigger) WorstWait(idle time.Duration) (wait time.Duration, forever bool) {
	if idle <= 0 {
		idle = time.Second
	}
	switch trigger.Kind() {
	case "every":
		return trigger.interval, false
	case "on_arrival":
		// A file that lands just after a check waits a whole check
		// interval, and the settle window then holds the update until the
		// input stops changing, for at most maxSettleWait windows.
		return trigger.interval + maxSettleWait*trigger.settle, false
	case "continuous":
		return idle, false
	case "cron":
		return largestCronGap(trigger.cron, time.Now())
	}
	return 0, true // manual, once
}

// largestCronGap returns the longest time between two runs of a cron
// expression, which is what a bound has to clear: the nominal period is
// not enough, because "0 9 * * 1" runs weekly, not hourly, and "0 0 1 * *"
// leaves 31 days between two runs in a long month.
func largestCronGap(cron *Cron, from time.Time) (gap time.Duration, forever bool) {
	if cron == nil {
		return 0, true
	}
	next := cron.Next(from)
	if next.IsZero() {
		return 0, true
	}
	// The wait starts when input lands, which can be just after a run, so
	// the first gap counts from the first run, not from now.
	start, gaps := next, 0
	for step := 0; step < cronGapSteps; step++ {
		later := cron.Next(next)
		if later.IsZero() {
			break
		}
		if between := later.Sub(next); between > gap {
			gap = between
		}
		next, gaps = later, gaps+1
		if next.Sub(start) >= cronGapSpan && gaps >= 2 {
			break
		}
	}
	if gaps == 0 {
		return 0, true // it matches once and never again
	}
	return gap, false
}

// TableFreshness describes a declaration after the whole pipeline has
// picked its trigger. A mode on one table affects every table's wait.
type TableFreshness struct {
	Table       string
	Declaration freshness.Declaration
	pipeline    *observe.PipelineInfo
	wait        time.Duration
	forever     bool
	info        *observe.TableInfo
}

// WorstWait describes the longest the trigger can leave input unread.
func (entry TableFreshness) WorstWait() string {
	if entry.forever {
		return "ever (it only runs when asked)"
	}
	return entry.wait.String()
}

// PlanFreshness resolves a pipeline's declarations without registering it
// with a service. It uses the same mode selection as Service.Add.
func PlanFreshness(info *observe.PipelineInfo, trigger Trigger, defaults freshness.Declaration) ([]TableFreshness, error) {
	plan, err := resolveDeclarations(info, trigger, defaults)
	if err != nil {
		return nil, err
	}
	return plan.declarations(0), nil
}

func (plan freshnessPlan) declarations(idle time.Duration) []TableFreshness {
	if len(plan.tables) == 0 {
		return nil
	}
	wait, forever := plan.trigger.WorstWait(idle)
	for index := range plan.tables {
		entry := &plan.tables[index]
		entry.Declaration.Mode, entry.Declaration.Every = plan.mode, plan.every
		entry.wait, entry.forever = wait, forever
	}
	return plan.tables
}

// CheckFreshness checks the registered pipelines with the service's trigger
// overrides and continuous idle time, before any updates run.
func (service *Service) CheckFreshness() (warnings []string, err error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	var tables []TableFreshness
	for _, pipeline := range service.pipes {
		plan, err := resolveDeclarations(pipeline.info, pipeline.configured, pipeline.fresh)
		if err != nil {
			return nil, err
		}
		tables = append(tables, plan.declarations(service.cfg.idle)...)
	}
	return CheckFreshness(tables)
}

// CheckFreshness compares each bound with its trigger and its upstream
// promises. Supply all pipelines together, in the desired diagnostic order.
func CheckFreshness(tables []TableFreshness) (warnings []string, err error) {
	var errs []error
	declared := make(map[*observe.TableInfo]*TableFreshness, len(tables))
	locations := make(map[string]*TableFreshness)
	for index := range tables {
		entry := &tables[index]
		if entry.Declaration.Bounded() {
			declared[entry.info] = entry
			if entry.info.Location != "" {
				locations[table.NormalizeLocation(entry.info.Location)] = entry
			}
		}
	}
	for index := range tables {
		entry := &tables[index]
		if !entry.Declaration.Bounded() {
			continue
		}
		report := func(message string) {
			if entry.Declaration.Fails() {
				errs = append(errs, errors.New(message))
			} else {
				warnings = append(warnings, message)
			}
		}
		possible, warning := entry.Declaration.Achievable(entry.wait, entry.forever)
		switch {
		case !possible:
			report(fmt.Sprintf("pipeline %s, table %s: freshness error_after %s cannot be met: "+
				"the trigger leaves input unread for %s. Choose a shorter interval or raise error_after.",
				entry.pipeline.Name, entry.Table, entry.Declaration.ErrorAfter, entry.WorstWait()))
		case warning:
			warnings = append(warnings, fmt.Sprintf("pipeline %s, table %s: freshness warn_after %s is not met by the trigger alone: "+
				"it leaves input unread for %s, so the table sits at the warning level on a quiet schedule",
				entry.pipeline.Name, entry.Table, entry.Declaration.WarnAfter, entry.WorstWait()))
		}
		// The downstream promise has to allow for both the upstream
		// promise and the wait before this pipeline can read the result.
		for _, input := range entry.info.Inputs {
			var upstream *TableFreshness
			if name, external := strings.CutPrefix(input, "source:"); external {
				source := entry.pipeline.Source(name)
				if source != nil && source.TableLocation != "" {
					upstream = locations[table.NormalizeLocation(source.TableLocation)]
				}
			} else {
				upstream = declared[entry.pipeline.Table(input)]
			}
			if upstream == nil || upstream == entry {
				continue
			}
			least := upstream.Declaration.ErrorAfter + entry.wait
			if entry.Declaration.ErrorAfter < least {
				report(fmt.Sprintf("pipeline %s, table %s: freshness error_after %s is shorter than what %s.%s promises (%s) plus this table's own wait (%s): "+
					"a table cannot be fresher than what it reads, so the bound needs to be at least %s",
					entry.pipeline.Name, entry.Table, entry.Declaration.ErrorAfter, upstream.pipeline.Name, upstream.Table,
					upstream.Declaration.ErrorAfter, entry.WorstWait(), least))
			}
		}
	}
	return warnings, errors.Join(errs...)
}
