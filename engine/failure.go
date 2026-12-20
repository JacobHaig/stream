package engine

import (
	"context"
	"errors"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
)

// Classifying failures. An event log is read by a dashboard in another
// process, often long after the run. "table orders: commit epoch 7: ..."
// is a sentence, not a value: counting failures by cause would mean
// matching on its text. So every failure event carries an ErrorKind as
// well, and this file is the one place that decides it.

// kindError marks an error with the step it failed in. guard adds it, so
// every call that runs user code or touches a source, a table or a sink is
// classified where it happens, not guessed later from its message.
type kindError struct {
	kind string
	err  error
}

func (marked *kindError) Error() string { return marked.err.Error() }
func (marked *kindError) Unwrap() error { return marked.err }

// withKind marks err with kind. It returns nil for nil, and leaves an
// error that is already marked as it is: the innermost step wins.
func withKind(kind string, err error) error {
	if err == nil {
		return nil
	}
	var existing *kindError
	if errors.As(err, &existing) {
		return err
	}
	return &kindError{kind: kind, err: err}
}

// orKind marks err with kind only if nothing else already says what it
// is. It is for a step that runs other people's work and cannot tell what
// went wrong inside it: computing an epoch is the compute step, but an
// expectation or a schema change that surfaces from the same call is not a
// compute failure and keeps the kind it already has.
func orKind(kind string, err error) error {
	if err == nil || kindOf(err) != ErrorKindOther {
		return err
	}
	return &kindError{kind: kind, err: err}
}

// ErrorKindOf returns the ErrorKind of an error that RunPipeline or Run
// returned: the step it failed in (ErrorKindSource, ErrorKindCompute ...),
// ErrorKindOther when nothing says, and "" for nil. A scheduler uses it
// to decide whether to try the update again.
func ErrorKindOf(err error) string { return kindOf(err) }

// kindOf returns the ErrorKind of err: the step it was marked with, else
// the kind its type or sentinel says. It returns "" for nil.
func kindOf(err error) string {
	if err == nil {
		return ""
	}
	var marked *kindError
	if errors.As(err, &marked) {
		return marked.kind
	}
	var expectationErr *dataflow.ExpectationError
	var gateErr *dataflow.GateError
	var waitingErr *waitingError
	var restoreErr *restoreFailed
	var budgetErr *BudgetError
	var timeoutErr *TimeoutError
	switch {
	case errors.As(err, &timeoutErr):
		return ErrorKindTimeout
	case errors.As(err, &budgetErr):
		return ErrorKindBudget
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return ErrorKindCanceled
	case errors.As(err, &waitingErr):
		return ErrorKindWaiting
	case errors.As(err, &expectationErr):
		return ErrorKindExpectation
	case errors.As(err, &gateErr):
		return ErrorKindGate
	case errors.Is(err, ErrUpstreamFailed):
		return ErrorKindUpstream
	case errors.As(err, &restoreErr), errors.Is(err, dataflow.ErrSnapshotMismatch):
		return ErrorKindState
	case errors.Is(err, dataflow.ErrSchemaChanged), errors.Is(err, dataflow.ErrNotAppendOnly):
		return ErrorKindSchema
	}
	return ErrorKindOther
}

// stepKind turns the "what" of a guard call into an ErrorKind. The what of
// every guard reads "<step> <name>: <action>" or just "<step>", so its
// first word is the step: source, table, sink, snapshot or restore.
func stepKind(what string) string {
	step, _, _ := strings.Cut(what, " ")
	switch step {
	case "source":
		return ErrorKindSource
	case "table":
		return ErrorKindTable
	case "sink":
		return ErrorKindSink
	case "snapshot", "restore":
		return ErrorKindState
	}
	return ErrorKindOther
}
