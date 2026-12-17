package engine

import "testing"

// TestRecomputeInChunks: a recompute that reads the kept tables a row at a
// time, one round of the graph per row, and compares what it holds a few
// rows at a time, commits what a single run commits. Each test compares the
// recomputed tables with a from-scratch run.
func TestRecomputeInChunks(t *testing.T) {
	setRecompute(t, 1, 1)
	for name, test := range map[string]func(*testing.T){
		"KeepsUnchangedTables": TestRecomputeKeepsUnchangedTables,
		"DecisionNames":        TestDecisionNamesChangedInputs,
		"KeepsState":           TestRecomputeKeepsState,
		"LookupJoin":           TestDynamicRecomputeLookupJoin,
		"Crash":                TestDynamicRecomputeCrash,
		"OnlyRecomputed":       TestRecomputedOnlyForRecomputedTables,
		"Widening":             TestDynamicWidening,
	} {
		t.Run(name, test)
	}
}
