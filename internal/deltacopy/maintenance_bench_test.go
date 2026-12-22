package deltacopy

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// One row here is a file action, the unit a checkpoint stores. The update
// starts at a 1M-file snapshot and adds another 10k files in the next log.
// No earlier log is present, so reading from version zero would fail.
func BenchmarkDeltaMaintenance(b *testing.B) {
	for _, step := range []string{"Checkpoint", "Cleanup"} {
		b.Run(step, func(b *testing.B) {
			for _, size := range []int{10000, 100000, 1000000, 0} {
				name, count, prior := strconv.Itoa(size), size, 0
				if size == 0 {
					name, count, prior = "Update1pct", 1010000, 1000000
				}
				b.Run(name, func(b *testing.B) {
					ctx := b.Context()
					bucket := storage.NewMem()
					put := func(key string, data []byte) {
						if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
							b.Fatal(err)
						}
					}
					adds := make([]addAction, count)
					for index := range adds {
						adds[index] = addAction{Path: "part-" + strconv.Itoa(index) + ".parquet", Size: 4096, ModificationTime: 123456789, DataChange: true}
					}
					putSnapshot := func(version int64, files []addAction) {
						changed := make(map[string]*fileAction, len(files))
						paths := make([]string, len(files))
						for index := range files {
							changed[files[index].Path] = addFile(&files[index])
							paths[index] = files[index].Path
						}
						var saved bytes.Buffer
						header := snapshotHeader{Format: snapshotFormat, Version: version}
						if err := writeSnapshot(&saved, header, nil, changed, sortedPaths(paths), 0); err != nil {
							b.Fatal(err)
						}
						put(snapshotKey(version), saved.Bytes())
					}
					if step == "Cleanup" {
						// One in a hundred files is an unreferenced attempt. Restore those
						// objects before each pass. All listed files predate the cutoff.
						kept := count - count/100
						if prior > 0 {
							kept = prior
						}
						putSnapshot(0, adds[:kept])
						for _, add := range adds[:kept] {
							put(add.Path, nil)
						}
						b.ReportAllocs()
						for b.Loop() {
							b.StopTimer()
							for _, add := range adds[kept:] {
								put(add.Path, nil)
							}
							b.StartTimer()
							if err := deleteDataFiles(ctx, bucket, 0, 1<<62); err != nil {
								b.Fatal(err)
							}
						}
						return
					}
					var snapshots []int64
					var version int64
					if prior > 0 {
						snapshots = []int64{0}
						putSnapshot(0, adds[:prior])
						version = 1
					}
					var log bytes.Buffer
					encoder := json.NewEncoder(&log)
					for _, add := range adds[prior:] {
						if err := encoder.Encode(struct {
							Add addAction `json:"add"`
						}{add}); err != nil {
							b.Fatal(err)
						}
					}
					put(logKey(version), log.Bytes())
					sink := New(Config{Location: "mem://bench"})
					b.ReportAllocs()
					for b.Loop() {
						base, err := buildSnapshot(ctx, bucket, snapshots, version, 0)
						if err != nil {
							b.Fatal(err)
						}
						if base != version-1 {
							b.Fatal("wrong replay")
						}
						if _, err := sink.writeCheckpoint(ctx, bucket, version, 0); err != nil {
							b.Fatal(err)
						}
						b.StopTimer()
						for _, key := range []string{checkpointKey(version), snapshotKey(version)} {
							if err := bucket.Delete(ctx, key); err != nil {
								b.Fatal(err)
							}
						}
						b.StartTimer()
					}
				})
			}
		})
	}
}

func sortedPaths(paths []string) []string {
	out := append([]string(nil), paths...)
	slices.Sort(out)
	return out
}
