package engine

import (
	"context"
	"errors"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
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

// tableFailure is a refusal of one table's output by the audit: it names
// the table, so that the failure can be shown beside the table's plan.
type tableFailure struct {
	table string
	err   error
}

func (failure *tableFailure) Error() string {
	return "table " + failure.table + ": " + failure.err.Error()
}
func (failure *tableFailure) Unwrap() error { return failure.err }

// failureAt says where an epoch failed: the table whose rule or operator
// failed, and the operator, as far as the error tells. Both are "" when
// it does not, such as for a source that could not be read.
func (run *runner) failureAt(err error) (table, operator string) {
	var gateErr *dataflow.GateError
	if errors.As(err, &gateErr) {
		return gateErr.Table, "gate " + gateErr.Gate
	}
	var expectationErr *dataflow.ExpectationError
	if errors.As(err, &expectationErr) {
		return expectationErr.Table, "expect " + expectationErr.Expectation
	}
	var audited *tableFailure
	if errors.As(err, &audited) {
		return audited.table, ""
	}
	var nodeErr *dataflow.NodeError
	if !errors.As(err, &nodeErr) {
		return "", ""
	}
	if run.prog != nil {
		for _, info := range run.prog.tables {
			if found := explainOf(info.Explain, int(nodeErr.Node)); found != nil {
				return info.Name, strings.TrimSpace(found.Op + " " + found.Detail)
			}
		}
	}
	return "", nodeErr.Label
}

// explainOf finds the operator a node runs in a table's operator tree, nil
// when the table has none that it runs.
func explainOf(tree *plan.Explain, node int) *plan.Explain {
	if tree == nil {
		return nil
	}
	if tree.NodeID == node {
		return tree
	}
	for _, child := range tree.Children {
		if found := explainOf(child, node); found != nil {
			return found
		}
	}
	return nil
}
