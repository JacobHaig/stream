package dataflow

// Raise stops the operator that calls it with err. It is for a function
// that has no error result but can meet a row it cannot compute, such as an
// expression evaluated for each row whose integer arithmetic leaves the
// range of an int64. Graph.Exec returns err, wrapped with the operator's
// label, as the error of the run. There is no stack in it: the cause is the
// data, not a bug.
//
// A caller that evaluates such a function outside Graph.Exec recovers the
// error with Raised.
func Raise(err error) { panic(raised{err: err}) }

// raised is the value Raise panics with.
type raised struct{ err error }

// Raised returns the error that Raise was called with, when recovered is
// the value of a panic that Raise caused.
func Raised(recovered any) (error, bool) {
	if raise, isRaised := recovered.(raised); isRaised {
		return raise.err, true
	}
	return nil, false
}
