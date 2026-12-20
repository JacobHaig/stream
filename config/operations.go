package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The settings that say how the service runs a pipeline from day to day:
// how long one update may take, how a failed update is tried again, and
// which pipeline of a full compute pool goes first.

// FailureKinds are the kinds of failure a retry policy can name in its on
// list. They are the engine's error kinds (engine.ErrorKind*) that mean a
// failure: "waiting" and "canceled" are not failures, so they are not
// here.
var FailureKinds = []string{"source", "compute", "table", "sink", "state", "checkpoint", "expectation", "gate",
	"schema", "contract", "upstream", "timeout", "budget_exceeded", "other"}

// Retries is how the service tries a failed update again. The zero value
// is the service's own behavior: it tries again for as long as the
// pipeline fails, with a delay that starts at 30s and doubles up to 10
// minutes.
type Retries struct {
	// Count is how many times a failed update is tried again before the
	// pipeline stops trying by itself. nil sets no limit. 0 never tries
	// again: the next update waits for a person (run, full refresh, or a
	// settings change).
	Count *int
	// Backoff is the delay before the first retry; it doubles after each
	// failure. 0 is the service's default (30s).
	Backoff time.Duration
	// MaxBackoff is the largest delay. 0 is 10 minutes.
	MaxBackoff time.Duration
	// Kinds lists the failure kinds that are tried again (FailureKinds). A
	// failure of another kind stops the pipeline at once. Empty tries
	// every kind again.
	Kinds []string
}

// IsZero reports whether the policy is the service's default.
func (retries Retries) IsZero() bool {
	return retries.Count == nil && retries.Backoff == 0 && retries.MaxBackoff == 0 && len(retries.Kinds) == 0
}

// clone returns a copy that shares nothing with retries.
func (retries Retries) clone() Retries {
	if retries.Count != nil {
		retries.Count = new(*retries.Count)
	}
	retries.Kinds = slices.Clone(retries.Kinds)
	return retries
}

// Equal reports whether two policies say the same thing.
func (retries Retries) Equal(other Retries) bool {
	sameCount := retries.Count == nil && other.Count == nil ||
		retries.Count != nil && other.Count != nil && *retries.Count == *other.Count
	return sameCount && retries.Backoff == other.Backoff && retries.MaxBackoff == other.MaxBackoff &&
		slices.Equal(retries.Kinds, other.Kinds)
}

// RetrySpec is a retry policy as the API and the saved settings write it,
// with durations as text ("30s", "10m").
type RetrySpec struct {
	Count      *int     `json:"count,omitempty"`
	Backoff    string   `json:"backoff,omitempty"`
	MaxBackoff string   `json:"max_backoff,omitempty"`
	Kinds      []string `json:"on,omitempty"`
}

// Spec returns the policy as a RetrySpec.
func (retries Retries) Spec() RetrySpec {
	out := RetrySpec{Kinds: slices.Clone(retries.Kinds)}
	if retries.Count != nil {
		out.Count = new(*retries.Count)
	}
	if retries.Backoff > 0 {
		out.Backoff = formatDuration(retries.Backoff)
	}
	if retries.MaxBackoff > 0 {
		out.MaxBackoff = formatDuration(retries.MaxBackoff)
	}
	return out
}

// Retries checks the spec and returns its policy.
func (spec RetrySpec) Retries() (Retries, error) {
	var out Retries
	var errs []error
	if spec.Count != nil {
		if *spec.Count < 0 {
			errs = append(errs, errors.New("count must be 0 or more"))
		} else {
			out.Count = new(*spec.Count)
		}
	}
	duration := func(field, text string) time.Duration {
		if strings.TrimSpace(text) == "" {
			return 0
		}
		value, err := parseDuration(strings.TrimSpace(text))
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %v", field, err))
		case value <= 0:
			errs = append(errs, fmt.Errorf("%s must be more than 0", field))
		}
		return value
	}
	out.Backoff = duration("backoff", spec.Backoff)
	out.MaxBackoff = duration("max_backoff", spec.MaxBackoff)
	if out.Backoff > 0 && out.MaxBackoff > 0 && out.MaxBackoff < out.Backoff {
		errs = append(errs, fmt.Errorf("max_backoff (%s) is less than backoff (%s)", spec.MaxBackoff, spec.Backoff))
	}
	for _, kind := range spec.Kinds {
		kind = strings.TrimSpace(kind)
		if !slices.Contains(FailureKinds, kind) {
			errs = append(errs, fmt.Errorf("on: unknown failure kind %q (kinds: %s)", kind, strings.Join(FailureKinds, ", ")))
			continue
		}
		if !slices.Contains(out.Kinds, kind) {
			out.Kinds = append(out.Kinds, kind)
		}
	}
	return out, errors.Join(errs...)
}

// ParseTimeout reads an update timeout as the API writes it: a duration
// such as "30m", or "" or "0" for no timeout.
func ParseTimeout(text string) (time.Duration, error) {
	text = strings.TrimSpace(text)
	if text == "" || text == "0" {
		return 0, nil
	}
	value, err := parseDuration(text)
	if err != nil {
		return 0, err
	}
	if value < 0 {
		return 0, errors.New("must be 0 or more")
	}
	return value, nil
}

// FormatTimeout writes an update timeout as ParseTimeout reads it, ""
// for none.
func FormatTimeout(timeout time.Duration) string {
	if timeout <= 0 {
		return ""
	}
	return formatDuration(timeout)
}

// retries decodes a retries block. A pipeline's own block replaces the
// defaults' block whole: a half-inherited policy is one nobody means.
func (dec *decoder) retries(block *node, what string, out *Retries) {
	if block.null {
		return
	}
	var spec RetrySpec
	fields := map[string]*node{}
	dec.mapping(block, what, retriesKeys, func(key string, value *node) {
		if value.null {
			return
		}
		fields[key] = value
		field := what + "." + key
		switch key {
		case "count":
			count := 0
			dec.integer(value, field, 0, &count)
			spec.Count = &count
		case "backoff":
			dec.str(value, field, &spec.Backoff)
		case "max_backoff":
			dec.str(value, field, &spec.MaxBackoff)
		case "on":
			spec.Kinds = dec.list(value, field)
		}
	})
	retries, err := spec.Retries()
	if err != nil {
		for _, problem := range splitJoined(err) {
			key, _, _ := strings.Cut(problem, ":")
			key, _, _ = strings.Cut(key, " ")
			place := block
			if found := fields[key]; found != nil {
				place = found
			}
			dec.errorf(place, "%s.%s", what, problem)
		}
		return
	}
	*out = retries
}

// writeOperations writes a pipeline's timeout, retries and priority, and
// nothing for the ones it leaves at their defaults.
func writeOperations(out *strings.Builder, pad string, settings Settings) {
	if settings.Timeout > 0 {
		fmt.Fprintf(out, "%stimeout: %s\n", pad, formatDuration(settings.Timeout))
	}
	if !settings.Retries.IsZero() {
		spec := settings.Retries.Spec()
		var parts []string
		if spec.Count != nil {
			parts = append(parts, fmt.Sprintf("count: %d", *spec.Count))
		}
		if spec.Backoff != "" {
			parts = append(parts, "backoff: "+spec.Backoff)
		}
		if spec.MaxBackoff != "" {
			parts = append(parts, "max_backoff: "+spec.MaxBackoff)
		}
		if len(spec.Kinds) > 0 {
			parts = append(parts, "on: ["+strings.Join(spec.Kinds, ", ")+"]")
		}
		fmt.Fprintf(out, "%sretries: { %s }\n", pad, strings.Join(parts, ", "))
	}
	if settings.Priority != 0 {
		fmt.Fprintf(out, "%spriority: %d\n", pad, settings.Priority)
	}
	if settings.RunAs != "" {
		fmt.Fprintf(out, "%srun_as: %s\n", pad, settings.RunAs)
	}
}
