package table_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// pausingBucket runs a hook once, just before the first delete of a key
// under prefix, and then deletes as asked. It puts a tag write at the
// worst moment for clean-up: after clean-up decided what to delete, and
// before it deletes.
type pausingBucket struct {
	storage.Bucket
	prefix string
	once   sync.Once
	hook   func()
}

func (bucket *pausingBucket) Delete(ctx context.Context, key string) error {
	if strings.HasPrefix(key, bucket.prefix) {
		bucket.once.Do(bucket.hook)
	}
	return bucket.Bucket.Delete(ctx, key)
}

// pauseBeforeDelete returns a context whose storage runs hook before the
// first delete of a key under prefix.
func pauseBeforeDelete(ctx context.Context, prefix string, hook func()) context.Context {
	return storage.WithOpener(ctx, func(ctx context.Context, url string) (storage.Bucket, error) {
		bucket, err := storage.Open(storage.WithOpener(ctx, nil), url)
		if err != nil {
			return nil, err
		}
		return &pausingBucket{Bucket: bucket, prefix: prefix, hook: hook}, nil
	})
}

// cleanUpTable writes four versions, packs the files and writes a
// checkpoint, so that clean-up with no retention has old data files and
// old log entries to delete. It returns the rows of version 2.
func cleanUpTable(t *testing.T, loc string) map[string]int64 {
	t.Helper()
	ctx := t.Context()
	travelTable(t, loc)
	writer := mustOpen(t, loc, writerA)
	commitRows(t, writer, 4, travelSchema, zset.Insert(travelRow(4, "four")))
	want := map[string]int64{}
	for key, weight := range readAt(t, loc, 2) {
		want[key.String()] = weight
	}
	if _, err := table.Optimize(ctx, loc, table.TargetFileSize(1<<20)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Checkpoint(ctx, loc); err != nil {
		t.Fatal(err)
	}
	settle()
	return want
}

// readable reports whether version reads as want.
func readable(ctx context.Context, loc string, version int64, want map[string]int64) error {
	snapshot, err := table.Read(ctx, loc, table.AtVersion(version))
	if err != nil {
		return err
	}
	got := map[string]int64{}
	for key, weight := range zset.ToMap(snapshot.Rows) {
		got[key.String()] = weight
	}
	if !maps.Equal(got, want) {
		return fmt.Errorf("version %d = %v, want %v", version, got, want)
	}
	return nil
}

// TestATagCreatedDuringCleanUpIsSafe puts a tag write between the moment
// clean-up decides what to delete and its first delete. Either the tag
// write fails, or the tagged version still reads after the clean-up. A tag
// that names data clean-up deleted is the race ADR-0033 left open.
func TestATagCreatedDuringCleanUpIsSafe(t *testing.T) {
	clean := []table.VacuumOption{table.Retention(0), table.AllowShortRetention()}
	for _, operation := range []struct {
		name, prefix string
		run          func(ctx context.Context, loc string) error
	}{
		{"vacuum", "data/", func(ctx context.Context, loc string) error {
			_, err := table.Vacuum(ctx, loc, clean...)
			return err
		}},
		{"clean log", "_log/", func(ctx context.Context, loc string) error {
			_, err := table.CleanLog(ctx, loc, clean...)
			return err
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				want := cleanUpTable(t, loc)
				var tagErr error
				ctx := pauseBeforeDelete(t.Context(), operation.prefix, func() {
					_, tagErr = table.CreateTag(t.Context(), loc, table.Tag{Name: "late", Version: 2})
				})
				if err := operation.run(ctx, loc); err != nil {
					t.Fatal(err)
				}
				if tagErr != nil {
					if !errors.Is(tagErr, table.ErrCleanUpRunning) {
						t.Fatalf("the tag write failed with %v, want ErrCleanUpRunning", tagErr)
					}
					if _, err := table.ReadTag(t.Context(), loc, "late"); !errors.Is(err, table.ErrNoTag) {
						t.Fatalf("a failed tag write left a tag: %v", err)
					}
					t.Log("the tag write saw the clean-up and failed:", tagErr)
					return
				}
				if err := readable(t.Context(), loc, 2, want); err != nil {
					t.Fatalf("the tag was created, but clean-up deleted what it pins: %v", err)
				}
			})
		})
	}
}

// TestTagsAndCleanUpRace runs clean-up and tag writes at the same time,
// many times. Whatever the order, every tag that exists afterwards reads.
func TestTagsAndCleanUpRace(t *testing.T) {
	clean := []table.VacuumOption{table.Retention(0), table.AllowShortRetention()}
	for round := range 8 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				ctx := t.Context()
				cleanUpTable(t, loc)
				wants := map[int64]map[string]int64{}
				for version := int64(1); version <= 6; version++ {
					want := map[string]int64{}
					snapshot, err := table.Read(ctx, loc, table.AtVersion(version))
					if err != nil {
						t.Fatal(err)
					}
					for key, weight := range zset.ToMap(snapshot.Rows) {
						want[key.String()] = weight
					}
					wants[version] = want
				}
				var group sync.WaitGroup
				var refused atomic.Int64
				for version := int64(1); version <= 6; version++ {
					group.Go(func() {
						_, err := table.CreateTag(ctx, loc, table.Tag{Name: fmt.Sprintf("v%d", version), Version: version})
						switch {
						case errors.Is(err, table.ErrCleanUpRunning):
							refused.Add(1)
						case err != nil && !strings.Contains(err.Error(), "clean-up deleted") && !strings.Contains(err.Error(), "does not exist"):
							t.Errorf("tag version %d: %v", version, err)
						}
					})
				}
				group.Go(func() {
					if _, err := table.CleanLog(ctx, loc, clean...); err != nil {
						t.Errorf("clean log: %v", err)
					}
				})
				group.Go(func() {
					if _, err := table.Vacuum(ctx, loc, clean...); err != nil {
						t.Errorf("vacuum: %v", err)
					}
				})
				group.Wait()
				tags, err := table.Tags(ctx, loc)
				if err != nil {
					t.Fatal(err)
				}
				for _, tag := range tags {
					if err := readable(ctx, loc, tag.Version, wants[tag.Version]); err != nil {
						t.Errorf("tag %s survived the race but does not read: %v", tag.Name, err)
					}
				}
			})
		})
	}
}
