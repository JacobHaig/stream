package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/drive"
	"github.com/uhstray-io/stream/storage"
)

// driveLine is a drive warning as it is logged.
type driveLine struct {
	Level      string   `json:"level"`
	Message    string   `json:"msg"`
	Location   string   `json:"location"`
	FileSystem string   `json:"file_system"`
	Drive      string   `json:"drive"`
	Sync       string   `json:"sync"`
	Stores     []string `json:"stores"`
}

// driveLines returns the drive warnings in a JSON log.
func driveLines(t *testing.T, log *bytes.Buffer) []driveLine {
	t.Helper()
	var found []driveLine
	for text := range strings.Lines(log.String()) {
		var line driveLine
		if err := json.Unmarshal([]byte(text), &line); err != nil {
			t.Fatal(err)
		}
		if line.Drive != "" {
			found = append(found, line)
		}
	}
	return found
}

// putOnDrives says which kind of drive a path is on, by the first folder of
// folders that holds it.
func putOnDrives(t *testing.T, folders map[string]drive.Kind) {
	t.Helper()
	was := drive.KindAt
	t.Cleanup(func() { drive.KindAt = was })
	drive.KindAt = func(path string) (string, drive.Kind, error) {
		for folder, kind := range folders {
			if path == folder || strings.HasPrefix(path, folder+string(filepath.Separator)) {
				return string(kind) + "fs", kind, nil
			}
		}
		return "localfs", drive.Local, nil
	}
}

// localLake is a lake on disk with one file to read.
func localLake(t *testing.T) *lake {
	t.Helper()
	dir := t.TempDir()
	onDisk := &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), ckpt: filepath.Join(dir, "ckpt")}
	for _, folder := range []string{onDisk.storage, onDisk.ckpt} {
		if err := os.Mkdir(folder, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	onDisk.drop(`{"id":0,"user":"a","amount":10}`)
	return onDisk
}

// TestRunWarnsOfItsDrives runs a pipeline with its checkpoints and tables on
// each kind of drive. The run commits whatever the drive is, and warns once
// for each kind that may lose a commit.
func TestRunWarnsOfItsDrives(t *testing.T) {
	tables := []string{"shop.bronze", "shop.gold", "shop.silver_all", "shop.silver_cols"}
	for _, test := range []struct {
		name                string
		checkpoints, tables drive.Kind
		want                map[string][]string // kind of drive to what it stores
	}{
		{"all local", drive.Local, drive.Local, nil},
		{"all on a share", drive.Network, drive.Network,
			map[string][]string{"network": append([]string{"checkpoints"}, tables...)}},
		{"tables on a share", drive.Local, drive.Network, map[string][]string{"network": tables}},
		{"checkpoints on a share", drive.Network, drive.Local, map[string][]string{"network": {"checkpoints"}}},
		{"unknown and in memory", drive.Unknown, drive.Memory,
			map[string][]string{"unknown": {"checkpoints"}, "memory": tables}},
	} {
		t.Run(test.name, func(t *testing.T) {
			onDisk := localLake(t)
			putOnDrives(t, map[string]drive.Kind{onDisk.ckpt: test.checkpoints, onDisk.storage: test.tables})
			var log bytes.Buffer
			onDisk.mustRun(medallion(onDisk, ""), Logger(slog.New(slog.NewJSONHandler(&log, nil))))

			lines := driveLines(t, &log)
			if len(lines) != len(test.want) {
				t.Fatalf("%d drive warnings, want %d: %+v", len(lines), len(test.want), lines)
			}
			for _, line := range lines {
				slices.Sort(line.Stores)
				if !slices.Equal(line.Stores, test.want[line.Drive]) {
					t.Errorf("%s stores %v, want %v", line.Drive, line.Stores, test.want[line.Drive])
				}
				if line.Level != "WARN" || line.FileSystem != line.Drive+"fs" || line.Sync == "refused" ||
					!strings.Contains(line.Message, line.Location) {
					t.Errorf("warning %+v", line)
				}
			}
		})
	}
}

// TestServiceWarnsOfItsDrivesOnce: a service warns when it takes the
// checkpoint location, and not again for each update.
func TestServiceWarnsOfItsDrivesOnce(t *testing.T) {
	onDisk := localLake(t)
	putOnDrives(t, map[string]drive.Kind{onDisk.ckpt: drive.Network, onDisk.storage: drive.Network})
	var log bytes.Buffer
	service := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, "")}, Logger(slog.New(slog.NewJSONHandler(&log, nil))))
	for range 3 {
		onDisk.drop(`{"id":1,"user":"b","amount":4}`)
		if update := mustUpdate(t, service, "shop", RunOptions{}); update.Epochs != 1 {
			t.Fatalf("%d epochs, want 1", update.Epochs)
		}
	}
	if lines := driveLines(t, &log); len(lines) != 1 {
		t.Errorf("%d drive warnings in 3 updates, want 1: %+v", len(lines), lines)
	}
}

// TestDriveWarningCreatesNoFolder: the look at a table's drive must leave
// the creation of its folder to the run.
func TestDriveWarningCreatesNoFolder(t *testing.T) {
	onDisk := localLake(t)
	putOnDrives(t, map[string]drive.Kind{onDisk.storage: drive.Network})
	var log bytes.Buffer
	opts := testOpts(onDisk.ckpt, Logger(slog.New(slog.NewJSONHandler(&log, nil))))
	engine := New(opts...)
	if err := engine.Add(medallion(onDisk, ""), Triggered()); err != nil {
		t.Fatal(err)
	}
	root, err := storage.Open(t.Context(), onDisk.ckpt)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // an engine says a thing once
		engine.warnOfDrives(t.Context(), engine.driveUses(t.Context(), root, engine.defs))
	}
	if lines := driveLines(t, &log); len(lines) != 1 || len(lines[0].Stores) != 4 {
		t.Errorf("drive warnings %+v, want one for four tables", lines)
	}
	if _, err := os.Stat(filepath.Join(onDisk.storage, "bronze")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the table's folder was created: %v", err)
	}
}

// wantStores checks that each logged drive warning is about a network drive,
// and what each says is stored there, in the order they were logged.
func wantStores(t *testing.T, when string, log *bytes.Buffer, want ...[]string) {
	t.Helper()
	lines := driveLines(t, log)
	same := slices.EqualFunc(lines, want, func(line driveLine, stores []string) bool {
		return line.Drive == "network" && slices.Equal(line.Stores, stores)
	})
	if !same {
		t.Errorf("%s: drive warnings %+v, want %v", when, lines, want)
	}
}

// startings are the two ways to start an engine.
var startings = map[string]func(context.Context, *Engine) error{
	"Run": func(ctx context.Context, engine *Engine) error { return engine.Run(ctx) },
	"RunPipeline": func(ctx context.Context, engine *Engine) error {
		_, err := engine.RunPipeline(ctx, "shop", RunOptions{})
		return err
	},
}

// TestARefusedEngineWarnsOfItsCheckpoints: an engine that does not get the
// lease, because another one holds it, says what drive the checkpoints are
// on and returns the lease's error. Tries after that are silent, and the one
// that gets the lease warns of the tables only.
func TestARefusedEngineWarnsOfItsCheckpoints(t *testing.T) {
	for name, start := range startings {
		t.Run(name, func(t *testing.T) {
			onDisk := localLake(t)
			putOnDrives(t, map[string]drive.Kind{onDisk.ckpt: drive.Network, onDisk.storage: drive.Network})
			first := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, "")})
			mustUpdate(t, first, "shop", RunOptions{})

			var log bytes.Buffer
			second := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, "")}, Logger(slog.New(slog.NewJSONHandler(&log, nil))))
			for range 3 {
				if err := start(t.Context(), second); !errors.Is(err, ErrCheckpointsInUse) {
					t.Fatalf("a second engine = %v, want %v", err, ErrCheckpointsInUse)
				}
			}
			wantStores(t, "refused three times", &log, []string{"checkpoints"})

			if err := first.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := start(t.Context(), second); err != nil {
				t.Fatal(err)
			}
			wantStores(t, "then started", &log, []string{"checkpoints"},
				[]string{"shop.bronze", "shop.silver_all", "shop.silver_cols", "shop.gold"})
		})
	}
}

// TestALeaseThatCannotBeWrittenWarns: the drive can be the very reason that
// the lease fails, as on WebDAV. The error is the one of the write.
func TestALeaseThatCannotBeWrittenWarns(t *testing.T) {
	for name, start := range startings {
		t.Run(name, func(t *testing.T) {
			onDisk := localLake(t)
			putOnDrives(t, map[string]drive.Kind{onDisk.ckpt: drive.Network})
			// A file where the folder of the lease has to be.
			if err := os.WriteFile(filepath.Join(onDisk.ckpt, "_lease"), nil, 0o644); err != nil {
				t.Fatal(err)
			}
			var log bytes.Buffer
			engine := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, "")}, Logger(slog.New(slog.NewJSONHandler(&log, nil))))
			err := start(t.Context(), engine)
			if err == nil || !strings.Contains(err.Error(), "take the checkpoint lease") {
				t.Errorf("a lease that cannot be written = %v", err)
			}
			wantStores(t, "after the failure", &log, []string{"checkpoints"})
		})
	}
}

// withExtra is the shop pipeline with one more table, stored at location.
func withExtra(onDisk *lake, location string) *dyn.Pipeline {
	pipeline := medallion(onDisk, "")
	pipeline.StreamingTable("extra", pipeline.ReadTable("bronze").Select("id"), dyn.Location(location))
	return pipeline
}

// TestReplaceWarnsOfNewTables: a definition that puts a table in a new place
// on a share is warned about, once it is in use. Tables that stay where they
// were are not mentioned again, whether or not they had a warning.
func TestReplaceWarnsOfNewTables(t *testing.T) {
	onDisk := localLake(t)
	share := t.TempDir()
	putOnDrives(t, map[string]drive.Kind{onDisk.storage: drive.Network, share: drive.Network})
	var log bytes.Buffer
	service := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, "")}, Logger(slog.New(slog.NewJSONHandler(&log, nil))))
	mustUpdate(t, service, "shop", RunOptions{})
	want := [][]string{{"shop.bronze", "shop.silver_all", "shop.silver_cols", "shop.gold"}}
	wantStores(t, "at start", &log, want...)

	mustReplace(t, service, medallion(onDisk, "amount > 1"))
	wantStores(t, "the same tables", &log, want...)

	refused := withExtra(onDisk, filepath.Join(share, "refused"))
	refused.StreamingTable("broken", refused.ReadTable("bronze").Select("missing"))
	if err := service.Replace(t.Context(), "shop", refused); err == nil {
		t.Fatal("a definition with an unknown column was taken")
	}
	wantStores(t, "a refused definition", &log, want...)

	mustReplace(t, service, withExtra(onDisk, filepath.Join(share, "extra")))
	want = append(want, []string{"shop.extra"})
	wantStores(t, "a new table", &log, want...)

	mustReplace(t, service, withExtra(onDisk, filepath.Join(share, "moved")))
	want = append(want, []string{"shop.extra"})
	wantStores(t, "a table that moved", &log, want...)

	mustReplace(t, service, withExtra(onDisk, filepath.Join(share, "extra")))
	mustUpdate(t, service, "shop", RunOptions{})
	wantStores(t, "a table that moved back", &log, want...)
}

// TestALookAtADriveHoldsNothingUp: a share that does not answer holds up the
// call that looks at it and nothing else. The status can be read, and
// updates run, of the replaced pipeline too.
func TestALookAtADriveHoldsNothingUp(t *testing.T) {
	onDisk := localLake(t)
	share := filepath.Join(t.TempDir(), "share")
	was := drive.KindAt
	t.Cleanup(func() { drive.KindAt = was })
	looks, answers := make(chan struct{}), make(chan struct{})
	drive.KindAt = func(path string) (string, drive.Kind, error) {
		// The look comes before any folder of the share exists, so it is at
		// the nearest one that does: the parent.
		if path == filepath.Dir(share) || path == onDisk.ckpt {
			looks <- struct{}{}
			<-answers
			return "nfs", drive.Network, nil
		}
		return "localfs", drive.Local, nil
	}
	var log bytes.Buffer
	service := serving(t, onDisk.ckpt, []Pipeline{medallion(onDisk, ""), lone(onDisk)}, Logger(slog.New(slog.NewJSONHandler(&log, nil))))

	for _, call := range []struct {
		name string
		run  func() error
	}{
		{"the first update", func() error {
			_, err := service.RunPipeline(t.Context(), "shop", RunOptions{})
			return err
		}},
		{"Replace", func() error { return service.Replace(t.Context(), "shop", withExtra(onDisk, share)) }},
	} {
		done := make(chan error, 1)
		go func() { done <- call.run() }()
		<-looks
		free := make(chan error, 1)
		go func() {
			service.Status()
			_, shop := service.RunPipeline(t.Context(), "shop", RunOptions{})
			_, other := service.RunPipeline(t.Context(), "lone", RunOptions{})
			free <- errors.Join(shop, other)
		}()
		select {
		case err := <-free:
			if err != nil {
				t.Errorf("updates during the look of %s: %v", call.name, err)
			}
		case <-time.After(30 * time.Second):
			t.Errorf("%s holds the engine up while it looks at a drive", call.name)
		}
		answers <- struct{}{}
		if err := <-done; err != nil {
			t.Errorf("%s: %v", call.name, err)
		}
	}
	wantStores(t, "in the end", &log, []string{"checkpoints"}, []string{"shop.extra"})
}
