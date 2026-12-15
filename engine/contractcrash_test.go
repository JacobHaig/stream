package engine

import (
	"errors"
	"testing"

	dyn "github.com/uhstray-io/stream"
)

// A declared key is checked against what the table held before the epoch.
// An epoch that failed after its tables committed runs again, in the same
// process or in the next one, and its own rows are not duplicates of
// themselves.
func TestDeclaredKeySurvivesARetryAndARestart(t *testing.T) {
	for name, firstEpoch := range map[string]bool{"first epoch": true, "later epoch": false} {
		for _, retries := range []int{0, 1} {
			testLake := newLake(t)
			pipeline := func() *dyn.Pipeline {
				return contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...)
			}
			want := 1
			if !firstEpoch {
				testLake.drop(`{"id":1,"amount":10}`)
				testLake.mustRun(pipeline())
				want = 2
			}
			testLake.drop(`{"id":2,"amount":20}`)
			_, err := testLake.run(pipeline(), Retries(retries), hookAt(hookAfterTables, errors.New("crash")))
			switch {
			case retries == 1 && err != nil:
				t.Errorf("%s: the retry failed: %v", name, err)
				continue
			case retries == 0 && err == nil:
				t.Fatalf("%s: the hook did not fail the run", name)
			case retries == 0:
				if _, err := testLake.run(pipeline()); err != nil {
					t.Errorf("%s: the restart failed: %v", name, err)
					continue
				}
			}
			if rows, _ := testLake.rows("bronze"); len(rows) != want {
				t.Fatalf("%s: bronze = %v, want %d rows", name, rows, want)
			}
			testLake.drop(`{"id":2,"amount":30}`)
			if _, err := testLake.run(pipeline()); err == nil {
				t.Errorf("%s: a key that is there already was committed again", name)
			}
		}
	}
}
