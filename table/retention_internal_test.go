package table

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

// TestOldestKeptVersion checks the retention rule on a log of ten
// versions, one an hour, the latest at now: a version is kept when it is
// one of the latest count versions, or when its commit is inside the time
// window, or both rules together; the latest version is always kept, and
// a log that was cleaned up stops the walk.
func TestOldestKeptVersion(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	tableStore := claimStore(t)
	rows := int64(0)
	for version := int64(1); version <= 10; version++ {
		data, err := json.Marshal(Commit{Version: version, Timestamp: now.Add(-time.Duration(10-version) * time.Hour), Rows: &rows,
			MinReaderVersion: SupportedReaderVersion, MinWriterVersion: SupportedWriterVersion})
		if err != nil {
			t.Fatal(err)
		}
		if err := tableStore.b.Put(ctx, logKey(version), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	for _, check := range []struct {
		name     string
		window   time.Duration
		versions int
		want     int64
	}{
		{"nothing but the latest", 0, 0, 10},
		{"the latest three by count", 0, 3, 8},
		{"one count keeps the latest only", 0, 1, 10},
		{"a window of two and a half hours", 150 * time.Minute, 0, 8},
		{"count wider than the window", 150 * time.Minute, 5, 6},
		{"window wider than the count", 150 * time.Minute, 2, 8},
		{"count past the start of the log", 0, 50, 1},
		{"window past the start of the log", 100 * time.Hour, 0, 1},
	} {
		t.Run(check.name, func(t *testing.T) {
			got, err := tableStore.oldestKeptVersion(ctx, 10, now.Add(-check.window), check.versions)
			if err != nil {
				t.Fatal(err)
			}
			if got != check.want {
				t.Fatalf("oldest kept = %d, want %d", got, check.want)
			}
		})
	}
	// After a log clean-up the walk stops at the oldest entry left.
	for version := int64(1); version <= 4; version++ {
		if err := tableStore.b.Delete(ctx, logKey(version)); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := tableStore.oldestKeptVersion(ctx, 10, now.Add(-100*time.Hour), 50); err != nil || got != 5 {
		t.Fatalf("oldest kept after a clean-up = %d (%v), want 5", got, err)
	}
}

// TestVacuumConfigDefaults checks how the rules follow from the options:
// KeepVersions alone sets no time rule for versions but keeps the file
// age floor of MinRetention, and a count below zero keeps nothing by
// count.
func TestVacuumConfigDefaults(t *testing.T) {
	for _, check := range []struct {
		name     string
		options  []VacuumOption
		period   time.Duration
		fileAge  time.Duration
		versions int
		fails    bool
	}{
		{"default", nil, DefaultRetention, DefaultRetention, 0, false},
		{"a period", []VacuumOption{Retention(2 * time.Hour)}, 2 * time.Hour, 2 * time.Hour, 0, false},
		{"a count alone", []VacuumOption{KeepVersions(4)}, 0, MinRetention, 4, false},
		{"both", []VacuumOption{KeepVersions(4), Retention(48 * time.Hour)}, 48 * time.Hour, 48 * time.Hour, 4, false},
		{"a negative count", []VacuumOption{KeepVersions(-3)}, DefaultRetention, DefaultRetention, 0, false},
		{"a short period", []VacuumOption{KeepVersions(4), Retention(time.Minute)}, 0, 0, 0, true},
		{"a short period, allowed", []VacuumOption{Retention(0), AllowShortRetention()}, 0, 0, 0, false},
	} {
		t.Run(check.name, func(t *testing.T) {
			var cfg vacuumConfig
			err := cfg.apply(check.options)
			if check.fails {
				if err == nil {
					t.Fatal("want an error")
				}
				return
			}
			if err != nil || cfg.retention != check.period || cfg.fileAge != check.fileAge || cfg.versions != check.versions {
				t.Fatalf("period %v, file age %v, count %d (%v), want %v, %v and %d",
					cfg.retention, cfg.fileAge, cfg.versions, err, check.period, check.fileAge, check.versions)
			}
		})
	}
}
