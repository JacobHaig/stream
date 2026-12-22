package deltacopy

import (
	"bytes"
	"encoding/json"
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
					if step == "Cleanup" {
						// One in a hundred files is an unreferenced attempt. Restore those
						// objects before each pass. All listed files predate the cutoff.
						kept := count - count/100
						if prior > 0 {
							kept = prior
						}
						live := logSnapshot{Adds: adds[:kept]}
						for _, add := range live.Adds {
							put(add.Path, nil)
						}
						b.ReportAllocs()
						for b.Loop() {
							b.StopTimer()
							for _, add := range adds[len(live.Adds):] {
								put(add.Path, nil)
							}
							b.StartTimer()
							if err := deleteDataFiles(ctx, bucket, live, copyState{}, 1<<62); err != nil {
								b.Fatal(err)
							}
						}
						return
					}
					var snapshots []int64
					var version int64
					if prior > 0 {
						snapshots = []int64{0}
						saved, err := json.Marshal(logSnapshot{Format: snapshotFormat, Adds: adds[:prior]})
						if err != nil {
							b.Fatal(err)
						}
						put(snapshotKey(0), saved)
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
					sink := new(Sink)
					b.ReportAllocs()
					for b.Loop() {
						replay, base, err := rebuild(ctx, bucket, snapshots, version)
						if err != nil {
							b.Fatal(err)
						}
						if base != version-1 || len(replay.adds) != count {
							b.Fatal("wrong replay")
						}
						if err := sink.writeCheckpoint(ctx, bucket, replay.snapshot()); err != nil {
							b.Fatal(err)
						}
						b.StopTimer()
						if err := bucket.Delete(ctx, checkpointKey(version)); err != nil {
							b.Fatal(err)
						}
						b.StartTimer()
					}
				})
			}
		})
	}
}
