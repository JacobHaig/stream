//go:build darwin || linux

package files

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/drive"
	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/storage"
)

func TestFreshFolderWatch(t *testing.T) {
	dir := t.TempDir()
	_, kind, err := drive.KindAt(dir)
	if err != nil || kind != drive.Local && kind != drive.Memory {
		t.Skip("requires a local drive")
	}
	bucket, err := storage.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	land := func(name string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{\"id\":1}\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	land("z")
	reader := Rows("landing", dir, JSON)
	reader.UseCheckpointArea(storage.NewMem())
	offset, err := reader.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	watch := reader.idle.rev.watch
	if watch == nil || !watch.unchanged() {
		t.Fatal("no watch after a complete listing of a fresh flat folder")
	}
	if _, same := reader.idle.unchanged(t.Context(), bucket, offset); !same {
		t.Fatal("fresh folder required another listing")
	}
	if _, same := reader.idle.unchanged(t.Context(), bucket, nil); same {
		t.Fatal("watch answered for an earlier offset")
	}
	// Simulate a directory timestamp tie. Both concurrent users of
	// this token must see the arrival even if one consumed the event.
	land("a")
	stamp := watch.info.ModTime()
	if err := os.Chtimes(dir, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if watch.unchanged() || watch.unchanged() {
		t.Fatal("a spent token was reused")
	}
	next, err := reader.Latest(t.Context(), offset)
	if err != nil || bytes.Equal(next, offset) {
		t.Fatalf("lower key missed: %v", err)
	}
	if err := os.Mkdir(filepath.Join(dir, "old"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Latest(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	if reader.idle.rev.watch != nil {
		t.Fatal("root watch trusted an empty subdirectory")
	}
	land("old/file")
	if count, _, _, err := reader.Backlog(t.Context(), next); err != nil || count != 1 {
		t.Fatalf("late partition file: %d, %v", count, err)
	}
}

func TestWatchExpiresAndOffsetsArePrivate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "part")
	if err := os.WriteFile(path, []byte("{\"id\":1}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	reader := Rows("landing", dir, JSON)
	now := time.Now()
	reader.idle.clock = func() time.Time { return now }
	reader.seals.clock = reader.idle.clock
	offset, err := reader.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(offset)
	offset[0] = '!'
	if _, err := reader.Latest(t.Context(), offset); err == nil {
		t.Fatal("idle check accepted modified bytes")
	}
	if _, err := reader.Read(t.Context(), nil, offset); err == nil {
		t.Fatal("read accepted modified bytes")
	}
	if err := os.WriteFile(path, []byte("{\"id\":123}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	now = now.Add(fullListEvery)
	if _, err := reader.Latest(t.Context(), original); err == nil {
		t.Fatal("watch hid a changed file after expiry")
	}
}

// A writer on another machine can add a file without sending this
// machine an event or changing the directory timestamp we see.
func TestRemoteLandingListsEveryPoll(t *testing.T) {
	for _, mount := range []struct {
		name string
		kind drive.Kind
	}{
		{"nfs", drive.Network}, {"smbfs", drive.Network}, {"cifs", drive.Network},
		{"afpfs", drive.Network}, {"ceph", drive.Network}, {"fuse", drive.Unknown}, {"macfuse", drive.Unknown},
	} {
		t.Run(mount.name, func(t *testing.T) {
			dir := t.TempDir()
			actual := drive.KindAt
			drive.KindAt = func(string) (string, drive.Kind, error) { return mount.name, mount.kind, nil }
			t.Cleanup(func() { drive.KindAt = actual })
			reader := Rows("landing", dir, JSON)
			land := func(key string, stamp time.Time) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, key), []byte("{\"id\":1}\n"), 0644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(dir, stamp, stamp); err != nil {
					t.Fatal(err)
				}
			}
			land("z", time.Now())
			offset, err := reader.Latest(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if reader.idle.rev.watch != nil {
				t.Fatal("armed a watch on a remote mount")
			}
			var meter filetiming.Timings
			filetiming.MeasureInto(&meter)
			defer filetiming.MeasureInto(nil)
			old := time.Now().Add(-time.Hour)
			for _, stamp := range []time.Time{time.Now(), old} {
				if err := os.Chtimes(dir, stamp, stamp); err != nil {
					t.Fatal(err)
				}
				meter.Reset()
				next, err := reader.Latest(t.Context(), offset)
				if err != nil || !bytes.Equal(next, offset) {
					t.Fatalf("idle offset moved: %v", err)
				}
				if count, _, _, err := reader.Backlog(t.Context(), offset); err != nil || count != 0 {
					t.Fatalf("backlog %d: %v", count, err)
				}
				if _, calls, _ := meter.List(); calls != 2 {
					t.Errorf("got %d listings in two polls with timestamp %v", calls, stamp)
				}
			}
			land("a", old)
			if count, _, _, err := reader.Backlog(t.Context(), offset); err != nil || count != 1 {
				t.Fatalf("first poll missed remote arrival: %d, %v", count, err)
			}
		})
	}
}

func TestFusePartitionIsNeverSealed(t *testing.T) {
	bucket, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	actual := drive.KindAt
	drive.KindAt = func(string) (string, drive.Kind, error) { return "fuse", drive.Unknown, nil }
	t.Cleanup(func() { drive.KindAt = actual })
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(bucket.Root(), old, old); err != nil {
		t.Fatal(err)
	}
	// A complete listing has proposed a boundary. The next listing
	// must not obtain a token for skipping the old partition.
	cache := sealCache{boundary: seal{after: "day=01/a"}}
	if start := cache.start(t.Context(), bucket, nil); start.token != "" || start.after != "" {
		t.Fatalf("trusted a FUSE partition: %+v", start)
	}
}
