package schedule

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// maxFailureBackoff is the largest delay before a failed pipeline is tried
// again, when its retry policy sets none.
const maxFailureBackoff = 10 * time.Minute

// Policy says how the service runs a pipeline's updates from day to day.
// The zero Policy is the service's default: no timeout, retries for as
// long as the pipeline fails, priority 0.
type Policy struct {
	// Timeout is how long one update may run; 0 sets no limit. An update
	// that runs longer stops between two steps and fails with the error
	// kind "timeout" (engine.ErrorKindTimeout).
	Timeout time.Duration
	// Retries is how a failed update is tried again.
	Retries Retries
	// Priority orders the updates that wait for a slot of the same compute
	// pool: higher first, and in the order they started to wait within
	// one priority.
	Priority int
	// RunAs names the identity the pipeline's updates run as (ADR-0039).
	// The service gives it to the engine (engine.RunOptions.RunAs), so
	// that each update records it beside its actor.
	RunAs string
}

// Retries is how a failed update is tried again without new input. The
// zero value tries again for as long as the pipeline fails, after a delay
// that starts at FailureBackoff and doubles up to 10 minutes.
type Retries struct {
	// Limited says that Count bounds the retries. Without it a failed
	// pipeline is tried again for as long as it fails.
	Limited bool
	// Count is how many times a failed update is tried again before the
	// pipeline stops trying by itself. A person starts it again with a
	// run, a full refresh or a settings change.
	Count int
	// Backoff is the delay before the first retry; it doubles after each
	// failure. 0 is the service's FailureBackoff.
	Backoff time.Duration
	// MaxBackoff is the largest delay; 0 is 10 minutes.
	MaxBackoff time.Duration
	// Kinds lists the failure kinds (engine.ErrorKind*) that are tried
	// again. A failure of another kind stops the pipeline at once. Empty
	// tries every kind again.
	Kinds []string
}

// WithPolicy sets the pipeline's policy: its update timeout, its retries
// and its priority in its compute pool.
func WithPolicy(policy Policy) PipelineOption {
	return func(pipeline *pipe) { pipeline.policy = policy.clone() }
}

func (policy Policy) clone() Policy {
	policy.Retries.Kinds = slices.Clone(policy.Retries.Kinds)
	return policy
}

// Equal reports whether two policies say the same thing.
func (policy Policy) Equal(other Policy) bool {
	return policy.Timeout == other.Timeout && policy.Priority == other.Priority && policy.RunAs == other.RunAs &&
		policy.Retries.Limited == other.Retries.Limited && policy.Retries.Count == other.Retries.Count &&
		policy.Retries.Backoff == other.Retries.Backoff && policy.Retries.MaxBackoff == other.Retries.MaxBackoff &&
		slices.Equal(policy.Retries.Kinds, other.Retries.Kinds)
}

// String describes the policy for an event, such as "timeout 30m,
// retries 3 on source, timeout, priority 5".
func (policy Policy) String() string {
	var parts []string
	if policy.Timeout > 0 {
		parts = append(parts, "timeout "+policy.Timeout.String())
	} else {
		parts = append(parts, "no timeout")
	}
	retries := "retries without limit"
	if policy.Retries.Limited {
		retries = fmt.Sprintf("retries %d", policy.Retries.Count)
	}
	if len(policy.Retries.Kinds) > 0 {
		retries += " on " + strings.Join(policy.Retries.Kinds, ", ")
	}
	parts = append(parts, retries, fmt.Sprintf("priority %d", policy.Priority))
	if policy.RunAs != "" {
		parts = append(parts, "runs as "+policy.RunAs)
	}
	return strings.Join(parts, ", ")
}

// retryDelay is how long the pipeline waits after its failures before it
// is tried again (with Service.mu held).
func (pipeline *pipe) retryDelay(base time.Duration) time.Duration {
	retries := pipeline.policy.Retries
	if retries.Backoff > 0 {
		base = retries.Backoff
	}
	largest := maxFailureBackoff
	if retries.MaxBackoff > 0 {
		largest = retries.MaxBackoff
	}
	delay := base
	for i := 1; i < pipeline.failures && delay < largest; i++ {
		delay *= 2
	}
	return min(delay, largest)
}

// giveUp decides, after a failed update with the error kind kind, whether
// the pipeline stops trying by itself (with Service.mu held). It returns
// why it stops, or "" when the failure is tried again.
func (pipeline *pipe) giveUp(kind string) string {
	retries := pipeline.policy.Retries
	if kind == "" {
		kind = engine.ErrorKindOther
	}
	if len(retries.Kinds) > 0 && !slices.Contains(retries.Kinds, kind) {
		return fmt.Sprintf("a %s failure is not tried again (retries.on is %s)", kind, strings.Join(retries.Kinds, ", "))
	}
	if retries.Limited && pipeline.failures > retries.Count {
		if retries.Count == 0 {
			return "a failed update is not tried again (retries.count is 0)"
		}
		return fmt.Sprintf("the update failed %d times in a row, and retries.count is %d", pipeline.failures, retries.Count)
	}
	return ""
}
