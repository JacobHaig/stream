package table_test

import (
	"fmt"
	"maps"
	"testing"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// maintenanceOp is one maintenance operation of the crash matrix.
type maintenanceOp struct {
	name string
	run  func(t *testing.T, loc string) error
	// keepsChangeFeed says the operation leaves the change feed of every
	// version readable from the beginning. Vacuum does not: with a zero
	// retention it deletes the files the older versions' feeds read, which
	// is the point of a retention window.
	keepsChangeFeed bool
}

func maintenanceOps() []maintenanceOp {
	return []maintenanceOp{{
		name: "optimize",
		run: func(t *testing.T, loc string) error {
			_, err := table.Optimize(t.Context(), loc, table.TargetFileSize(300))
			return err
		},
		keepsChangeFeed: true,
	}, {
		name: "optimize_then_checkpoint",
		run: func(t *testing.T, loc string) error {
			if _, err := table.Optimize(t.Context(), loc); err != nil {
				return err
			}
			_, err := table.Checkpoint(t.Context(), loc)
			return err
		},
		keepsChangeFeed: true,
	}, {
		name: "vacuum",
		run: func(t *testing.T, loc string) error {
			_, err := table.Vacuum(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
			return err
		},
	}, {
		name: "checkpoint",
		run: func(t *testing.T, loc string) error {
			_, err := table.Checkpoint(t.Context(), loc)
			return err
		},
		keepsChangeFeed: true,
	}, {
		name: "clean_log",
		run: func(t *testing.T, loc string) error {
			_, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
			return err
		},
	}}
}

// prepare brings the table at loc into the state the operation needs
// before its writes are recorded.
func (operation maintenanceOp) prepare(t *testing.T, loc string) {
	t.Helper()
	switch operation.name {
	case "vacuum":
		// Give vacuum something to collect, and make every file old
		// enough for a zero retention to reach it.
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(300)); err != nil {
			t.Fatal(err)
		}
		settle()
	case "clean_log":
		// There is nothing safe to delete below the newest checkpoint.
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		settle()
	}
}

// crashTable builds a table of several small commits in store, with one
// row taken back so that the files hold a retraction, and returns its
// location and contents.
func crashTable(t *testing.T, store *crashfs.Store) (string, map[rec]int64) {
	t.Helper()
	loc := store.URL("tbl")
	writer := mustOpen(t, loc, writerA)
	for epoch := range uint64(8) {
		mustCommit(t, writer, epoch+1, manyRows(int(epoch)*2, 2))
	}
	mustCommit(t, writer, 9, zset.Batch[rec]{{Row: manyRows(0, 1)[0].Row, Weight: -1}})
	return loc, snapshotMap(t, loc)
}

// Maintenance is crash-safe at every write it makes: whatever a crash
// leaves behind, the table still reads, holds the same contents, takes a
// new commit, and finishes the job when the operation runs again.
func TestMaintenanceCrashMatrix(t *testing.T) {
	for _, operation := range maintenanceOps() {
		t.Run(operation.name, func(t *testing.T) {
			t.Parallel()
			recorder := crashfs.New()
			loc, want := crashTable(t, recorder)
			operation.prepare(t, loc)
			want = snapshotMap(t, loc)
			mark := recorder.Mark()
			if err := operation.run(t, loc); err != nil {
				t.Fatalf("%s: %v", operation.name, err)
			}
			end := recorder.Len()
			if end == mark {
				t.Fatalf("%s wrote nothing; the matrix would prove nothing", operation.name)
			}
			t.Logf("%s wrote %d objects:\n%s", operation.name, end-mark, recorder.Trace(mark, end))
			if got := snapshotMap(t, loc); !maps.Equal(got, want) {
				t.Fatalf("%s changed the contents:\n got %v\nwant %v", operation.name, got, want)
			}

			variants := []struct {
				model crashfs.Model
				tear  bool
			}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
			for at := mark; at <= end; at++ {
				for _, variant := range variants {
					name := fmt.Sprintf("at_%d_%s", at-mark, variant.model)
					if variant.tear {
						name += "_torn"
					}
					t.Run(name, func(t *testing.T) {
						checkCrashedTable(t, recorder.Image(at, variant.model, variant.tear), operation, want)
					})
				}
			}
		})
	}
}

// checkCrashedTable checks one store a crash during maintenance could have
// left behind.
func checkCrashedTable(t *testing.T, image *crashfs.Store, operation maintenanceOp, want map[rec]int64) {
	t.Helper()
	loc := image.URL("tbl")

	// 1. What the next process finds, before it runs anything: the table
	// reads, and holds exactly what it held before the maintenance.
	if got := snapshotMap(t, loc); !maps.Equal(got, want) {
		t.Fatalf("after the crash the contents are wrong:\n got %v\nwant %v", got, want)
	}
	// 2. The change feed from the beginning still reads every version.
	if operation.keepsChangeFeed {
		for _, err := range table.Changes[rec](t.Context(), loc, 0) {
			if err != nil {
				t.Fatalf("read the change feed after the crash: %v", err)
			}
		}
	}
	// 3. A writer carries on from where the table is.
	writer := mustOpen(t, loc, writerA)
	epoch, committed, err := writer.LastEpoch(t.Context())
	if err != nil || !committed || epoch != 9 {
		t.Fatalf("last epoch after the crash = %d, %v, %v; want 9, true, nil", epoch, committed, err)
	}
	mustCommit(t, writer, 10, manyRows(100, 2))
	after := maps.Clone(want)
	for stored, weight := range zset.ToMap(manyRows(100, 2)) {
		after[stored] += weight
	}
	if got := snapshotMap(t, loc); !maps.Equal(got, after) {
		t.Fatalf("the commit after the crash gave:\n got %v\nwant %v", got, after)
	}
	// 4. Running the operation again finishes the job.
	if err := operation.run(t, loc); err != nil {
		t.Fatalf("%s again after the crash: %v", operation.name, err)
	}
	if got := snapshotMap(t, loc); !maps.Equal(got, after) {
		t.Fatalf("%s after the crash changed the contents:\n got %v\nwant %v", operation.name, got, after)
	}
}
