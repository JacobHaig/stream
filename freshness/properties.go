package freshness

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// The table properties a declaration is written as, in SQL TBLPROPERTIES
// and in the Go stream.Property option. They are the same names the
// stream.yaml freshness block uses, with a "freshness." prefix.
const (
	PropMeasure      = "freshness.measure"
	PropWarnAfter    = "freshness.warn_after"
	PropErrorAfter   = "freshness.error_after"
	PropEventColumn  = "freshness.event_column"
	PropMode         = "freshness.mode"
	PropEvery        = "freshness.every"
	PropUnachievable = "freshness.unachievable"
)

// Props lists every freshness table property.
var Props = []string{PropMeasure, PropWarnAfter, PropErrorAfter, PropEventColumn, PropMode, PropEvery, PropUnachievable}

// Prefix is what every freshness table property starts with.
const Prefix = "freshness."

// FromProperties reads a declaration from a table's properties. It returns
// the zero declaration when the table has none. An unknown freshness.*
// property, or a value that cannot be read, is an error; the bounds
// themselves are checked by Validate.
func FromProperties(properties map[string]string) (Declaration, error) {
	var declaration Declaration
	var errs []error
	for _, key := range slices.Sorted(maps.Keys(properties)) {
		if !strings.HasPrefix(key, Prefix) {
			continue
		}
		value := strings.TrimSpace(properties[key])
		switch key {
		case PropMeasure:
			declaration.Measure = Measure(strings.ToLower(value))
		case PropEventColumn:
			declaration.EventColumn = value
		case PropMode:
			declaration.Mode = Mode(strings.ToLower(value))
		case PropUnachievable:
			declaration.Unachievable = strings.ToLower(value)
		case PropWarnAfter, PropErrorAfter, PropEvery:
			duration, err := ParseDuration(value)
			if err != nil {
				errs = append(errs, fmt.Errorf("table property %s: %w", key, err))
				continue
			}
			switch key {
			case PropWarnAfter:
				declaration.WarnAfter = duration
			case PropErrorAfter:
				declaration.ErrorAfter = duration
			case PropEvery:
				declaration.Every = duration
			}
		default:
			errs = append(errs, fmt.Errorf("unknown table property %q: the freshness properties are %s", key, strings.Join(Props, ", ")))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return Declaration{}, err
	}
	return declaration, nil
}

// Properties writes the declaration as table properties, leaving out what
// it does not set. A table with no declaration gets no properties.
func (declaration Declaration) Properties() map[string]string {
	out := map[string]string{}
	if declaration.Measure != "" {
		out[PropMeasure] = string(declaration.Measure)
	}
	if declaration.WarnAfter > 0 {
		out[PropWarnAfter] = declaration.WarnAfter.String()
	}
	if declaration.ErrorAfter > 0 {
		out[PropErrorAfter] = declaration.ErrorAfter.String()
	}
	if declaration.EventColumn != "" {
		out[PropEventColumn] = declaration.EventColumn
	}
	if declaration.Mode != ModeNone {
		out[PropMode] = string(declaration.Mode)
	}
	if declaration.Every > 0 {
		out[PropEvery] = declaration.Every.String()
	}
	if declaration.Unachievable != "" {
		out[PropUnachievable] = declaration.Unachievable
	}
	return out
}

// Inherit returns the declaration with every field the table did not set
// taken from the pipeline's declaration. A table that sets any bound of
// its own keeps its whole bound, so that a shorter warn_after alone cannot
// be paired with an inherited, longer error_after by accident.
func (declaration Declaration) Inherit(from Declaration) Declaration {
	out := declaration
	if !declaration.hasBound() {
		out.Measure, out.WarnAfter, out.ErrorAfter, out.EventColumn = from.Measure, from.WarnAfter, from.ErrorAfter, from.EventColumn
	}
	if out.Mode == ModeNone {
		out.Mode, out.Every = from.Mode, from.Every
	}
	if out.Unachievable == "" {
		out.Unachievable = from.Unachievable
	}
	return out
}

// Resolve returns the one declaration that applies to a table, given every
// declaration that could, from the most specific to the least: a data
// contract's service level, then the table's own freshness.* properties,
// then the pipeline's freshness block. The first one that states a bound
// wins that bound whole; a mode and an unachievable policy are each taken
// from the first level that states one.
//
//	freshness.Resolve(contract, table, pipeline)
//
// The contract's bound wins because it is the one a consumer reads and
// relies on. A table property is the operator's local override of the
// pipeline default, so it sits below the contract and above the pipeline.
// Missing levels are passed as the zero Declaration, which states nothing
// and so changes nothing.
//
// Resolve exists so that this order lives in one place rather than in
// each caller's chain of Inherit calls.
func Resolve(declarations ...Declaration) Declaration {
	if len(declarations) == 0 {
		return Declaration{}
	}
	out := declarations[len(declarations)-1]
	for index := len(declarations) - 2; index >= 0; index-- {
		out = declarations[index].Inherit(out)
	}
	return out
}

// hasBound reports whether the table wrote any part of a bound itself.
func (declaration Declaration) hasBound() bool {
	return declaration.Measure != "" || declaration.WarnAfter != 0 || declaration.ErrorAfter != 0 || declaration.EventColumn != ""
}

// ParseDuration reads a duration the way stream.yaml writes one: the Go
// units (ns, us, ms, s, m, h) plus d for a day and w for a week, in one
// string such as 30s, 5m, 7d or 1h30m.
func ParseDuration(text string) (time.Duration, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, errors.New("empty duration")
	}
	if text == "0" {
		return 0, nil
	}
	if strings.ContainsAny(text, " \t") {
		return 0, fmt.Errorf("invalid duration %q: remove the spaces (write durations like 30s, 7d or 1h30m)", text)
	}
	units := []struct {
		name  string
		scale time.Duration
	}{
		{"ns", time.Nanosecond}, {"us", time.Microsecond}, {"µs", time.Microsecond},
		{"ms", time.Millisecond}, {"s", time.Second}, {"m", time.Minute},
		{"h", time.Hour}, {"d", 24 * time.Hour}, {"w", 7 * 24 * time.Hour},
	}
	negative := false
	rest := text
	if after, found := strings.CutPrefix(rest, "-"); found {
		negative, rest = true, after
	}
	var total float64
	for rest != "" {
		digits := 0
		for digits < len(rest) && (rest[digits] >= '0' && rest[digits] <= '9' || rest[digits] == '.') {
			digits++
		}
		if digits == 0 {
			return 0, fmt.Errorf("invalid duration %q: write durations like 30s, 7d or 1h30m", text)
		}
		var number float64
		if _, err := fmt.Sscanf(rest[:digits], "%g", &number); err != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", text, err)
		}
		rest = rest[digits:]
		matched := false
		for _, unit := range units {
			if strings.HasPrefix(rest, unit.name) {
				// ms and µs must beat m and s, and the table is in that
				// order, so the first match is the right one.
				total += number * float64(unit.scale)
				rest = rest[len(unit.name):]
				matched = true
				break
			}
		}
		if !matched {
			return 0, fmt.Errorf("invalid duration %q: write a unit (ns, us, ms, s, m, h, d or w)", text)
		}
	}
	if negative {
		total = -total
	}
	return time.Duration(total), nil
}
