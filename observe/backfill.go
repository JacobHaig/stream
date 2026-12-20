package observe

import (
	"slices"
	"time"
)

// BackfillState is the state of a backfill.
type BackfillState string

// The backfill states.
const (
	// BackfillRunning: a value runs or waits for its turn.
	BackfillRunning BackfillState = "running"
	// BackfillCompleted: every value completed.
	BackfillCompleted BackfillState = "completed"
	// BackfillFailed: a value failed; the values after it did not run.
	BackfillFailed BackfillState = "failed"
	// BackfillCanceled: a person canceled it.
	BackfillCanceled BackfillState = "canceled"
	// BackfillInterrupted: the service stopped while it ran. Resume runs
	// the values that did not complete.
	BackfillInterrupted BackfillState = "interrupted"
)

// Done reports whether the backfill has ended.
func (state BackfillState) Done() bool {
	return state == BackfillCompleted || state == BackfillFailed || state == BackfillCanceled || state == BackfillInterrupted
}

// ValueState is the state of one value of a backfill.
type ValueState string

// The value states.
const (
	ValuePending     ValueState = "pending"
	ValueRunning     ValueState = "running"
	ValueCompleted   ValueState = "completed"
	ValueFailed      ValueState = "failed"
	ValueCanceled    ValueState = "canceled"
	ValueInterrupted ValueState = "interrupted"
)

// Backfill is a run of a pipeline over a list of values of one parameter:
// one update per value, one after the other (ADR-0031).
type Backfill struct {
	// Number counts the pipeline's backfills from 1.
	Number    int64           `json:"id,string"`
	Pipeline  string          `json:"pipeline"`
	Parameter string          `json:"parameter"`
	State     BackfillState   `json:"state"`
	Actor     string          `json:"actor,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Compute   string          `json:"compute,omitempty"`
	Created   time.Time       `json:"created"`
	Ended     *time.Time      `json:"ended"`
	Error     string          `json:"error,omitempty"`
	Values    []BackfillValue `json:"values"`
}

// BackfillValue is one value of a backfill and the update that ran it.
type BackfillValue struct {
	Value string     `json:"value"`
	State ValueState `json:"state"`
	// UpdateID is the value's update, 0 before it is queued.
	UpdateID     int64  `json:"update_id,string,omitzero"`
	Rows         int64  `json:"rows"`
	RowsRead     int64  `json:"rows_read"`
	DurationMS   int64  `json:"duration_ms"`
	SettingsHash string `json:"settings_hash,omitempty"`
	Error        string `json:"error,omitempty"`
}

// Clone returns a copy that shares nothing with the backfill.
func (backfill Backfill) Clone() Backfill {
	backfill.Values = slices.Clone(backfill.Values)
	if backfill.Ended != nil {
		ended := *backfill.Ended
		backfill.Ended = &ended
	}
	return backfill
}

// Counts returns how many values completed, and how many there are.
func (backfill Backfill) Counts() (completed, total int) {
	for _, value := range backfill.Values {
		if value.State == ValueCompleted {
			completed++
		}
	}
	return completed, len(backfill.Values)
}
