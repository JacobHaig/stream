package engine

import "testing"

// TestRecomputeInChunks: a recompute that reads the kept tables a row at a
// time, one run of the graph per row, commits what a single run commits.
// Each test compares the recomputed tables with a from-scratch run.
func TestRecomputeInChunks(t *testing.T) {
	old := recomputeChunk
	recomputeChunk = 1
	t.Cleanup(func() { recomputeChunk = old })
	for name, test := range map[string]func(*testing.T){
		"KeepsUnchangedTables": TestRecomputeKeepsUnchangedTables,
		"DecisionNames":        TestDecisionNamesChangedInputs,
		"KeepsState":           TestRecomputeKeepsState,
		"LookupJoin":           TestDynamicRecomputeLookupJoin,
		"Crash":                TestDynamicRecomputeCrash,
		"OnlyRecomputed":       TestRecomputedOnlyForRecomputedTables,
	} {
		t.Run(name, test)
	}
}
