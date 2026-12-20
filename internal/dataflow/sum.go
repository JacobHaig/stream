package dataflow

import "slices"

// rowCount is a placeholder output that only knows its length.
type rowCount int

// Len returns the number of changes it stands for.
func (n rowCount) Len() int { return int(n) }

// SumResults returns one Result for several runs of the same graph over
// consecutive parts of one input (the rounds of a SplitRun). Statistics
// and row counts add up, the state counts included: an entry that several
// parts changed counts once per part. The number of entries held is the last run's, the state
// the runs ended with.
// The outputs and given values are replaced by placeholders that only
// report their length (a Len method), so the result does not keep the
// runs' batches; take what is needed from each run first. A given value
// that was nil in every run (a node that did not run) stays nil. Nil runs
// are skipped, so a sum can be built up one run at a time.
func SumResults(runs ...*Result) *Result {
	runs = slices.DeleteFunc(slices.Clone(runs), func(r *Result) bool { return r == nil })
	if len(runs) == 0 {
		return nil
	}
	n := len(runs[0].outputs)
	sum := &Result{outputs: make([]any, n), stats: make([]NodeStats, n)}
	counts := make([]int, n)
	ran := make([]bool, n)
	for _, r := range runs {
		for i := range n {
			counts[i] += lenOf(r.outputs[i])
			ran[i] = ran[i] || r.outputs[i] != nil
			sum.stats[i].RowsIn += r.stats[i].RowsIn
			sum.stats[i].RowsOut += r.stats[i].RowsOut
			sum.stats[i].Duration += r.stats[i].Duration
			sum.stats[i].State.Updated += r.stats[i].State.Updated
			sum.stats[i].State.Removed += r.stats[i].State.Removed
			sum.stats[i].State.Expired += r.stats[i].State.Expired
			sum.stats[i].Late += r.stats[i].Late
			// Rows is a level, not a total: the last run to hold the node
			// has the live number. Runs that did not hold it report 0, so
			// take the last non-zero one and keep 0 only if none ran.
			if rows := r.stats[i].State.Rows; rows != 0 {
				sum.stats[i].State.Rows = rows
			}
		}
	}
	for i := range n {
		if ran[i] {
			sum.outputs[i] = rowCount(counts[i])
		}
	}
	for _, r := range runs {
		for id, v := range r.given {
			if sum.given == nil {
				sum.given = map[NodeID]any{}
			}
			prev := sum.given[id]
			switch {
			case v == nil:
				if _, ok := sum.given[id]; !ok {
					sum.given[id] = nil
				}
			case prev == nil:
				sum.given[id] = rowCount(lenOf(v))
			default:
				sum.given[id] = rowCount(lenOf(prev) + lenOf(v))
			}
		}
	}
	return sum
}
