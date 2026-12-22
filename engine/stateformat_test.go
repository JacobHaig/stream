package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/storage"
)

// cdcAndCounts is a pipeline with every kind of saved state that dynamic
// rows have: both AUTO CDC tables, a join and an aggregate.
func cdcAndCounts(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("kept", dyn.Storage(lake.storage))
	events := pipeline.StreamingTable("events", pipeline.ReadFiles("user_files", lake.landing, dyn.JSON))
	users := pipeline.AutoCDC("users", pipeline.ReadTable("events"), dyn.Keys("id"), dyn.SequenceBy("seq"))
	pipeline.AutoCDC("history", pipeline.ReadTable("events"), dyn.Keys("id"), dyn.SequenceBy("seq"), dyn.SCD2())
	pipeline.MaterializedView("per_name", users.GroupBy("name").Agg(dyn.Count().As("count")))
	now := pipeline.ReadTable("users").SelectExpr("id AS person", "name AS now")
	pipeline.MaterializedView("latest", events.Join(now, "id = person").SelectExpr("id", "seq", "now"))
	return pipeline
}

var cdcAndCountsTables = []string{"events", "users", "history", "per_name", "latest"}

// people returns count events of people with ids from 100 on.
func people(count int) []string {
	events := make([]string, count)
	for index := range events {
		events[index] = fmt.Sprintf(`{"id":%d,"name":"person-%d","seq":1}`, 100+index, index)
	}
	return events
}

// readKey returns the bytes of an object.
func readKey(t *testing.T, bucket storage.Bucket, key string) []byte {
	t.Helper()
	file, err := bucket.Open(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestUnreadableStateAsksForAFullRefresh: an engine that meets state in a
// format it does not read fails with an error that says what to do, and
// changes nothing. So the build that wrote the state carries on from it as
// if the other had never run, and a full refresh by this one rebuilds the
// same tables.
func TestUnreadableStateAsksForAFullRefresh(t *testing.T) {
	newerVersion := func(state []byte) []byte {
		changed := bytes.Clone(state)
		changed[1] = 99
		return changed
	}
	newerFormat := func(state []byte) []byte {
		changed := bytes.Clone(state)
		changed[0] = 0xBF
		return changed
	}
	// change rewrites the state of the AUTO CDC tables in a manifest: a
	// full snapshot in its file, a small delta where it lies.
	change := func(rewrite func([]byte) []byte, deltas bool) func(*testing.T, storage.Bucket, *stateManifest) {
		return func(t *testing.T, bucket storage.Bucket, manifest *stateManifest) {
			changed := 0
			for index := range manifest.Nodes {
				node := &manifest.Nodes[index]
				if node.Table != "users" && node.Table != "history" {
					continue
				}
				for place := range node.Files {
					file := &node.Files[place]
					if file.Delta != deltas {
						continue
					}
					changed++
					if file.Data != nil {
						file.Data = rewrite(file.Data)
						continue
					}
					key := nodeKey(file.Epoch, node.ID)
					if err := bucket.Put(t.Context(), key, bytes.NewReader(rewrite(readKey(t, bucket, key)))); err != nil {
						t.Fatal(err)
					}
				}
			}
			if changed < 2 {
				t.Fatalf("changed %d pieces of state, want one of each AUTO CDC table", changed)
			}
		}
	}
	for _, testCase := range []struct {
		name     string
		change   func(*testing.T, storage.Bucket, *stateManifest)
		sentinel error
	}{
		{"a snapshot in a newer version", change(newerVersion, false), dataflow.ErrStateFormat},
		{"a delta in a newer version", change(newerVersion, true), dataflow.ErrStateFormat},
		{"a snapshot in an unknown format", change(newerFormat, false), dataflow.ErrStateFormat},
		{"a delta in an unknown format", change(newerFormat, true), dataflow.ErrStateFormat},
		{"a manifest in a newer version", func(_ *testing.T, _ storage.Bucket, manifest *stateManifest) {
			manifest.Version = manifestVersion + 1
		}, nil},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lake := newLake(t)
			// Enough people that the AUTO CDC tables keep deltas: a state
			// small enough to ride in the manifest is written in full.
			lake.drop(append(people(1000), `{"id":1,"name":"ada","seq":1}`, `{"id":2,"name":"bob","seq":1}`)...)
			lake.mustRun(cdcAndCounts(lake))
			lake.drop(`{"id":1,"name":"bob","seq":2}`)
			lake.mustRun(cdcAndCounts(lake))

			bucket := ckptBucket(t, lake.ckpt, "kept")
			latest := latestManifest(t, lake.ckpt, "kept")
			commitKey := epochKey(commitsDir, latest.Epoch, ".json")
			var record commitRecord
			if err := json.Unmarshal(readKey(t, bucket, commitKey), &record); err != nil {
				t.Fatal(err)
			}
			testCase.change(t, bucket, record.State)
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if err := bucket.Put(t.Context(), commitKey, bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			tables := map[string]map[string]int64{}
			for _, name := range cdcAndCountsTables {
				tables[name], _ = lake.rows(name)
			}

			lake.drop(`{"id":3,"name":"cleo","seq":1}`, `{"id":1,"name":"late","seq":0}`)
			_, err = lake.run(cdcAndCounts(lake))
			if err == nil {
				t.Fatal("the engine ran on state it cannot read")
			}
			if testCase.sentinel != nil && !errors.Is(err, testCase.sentinel) {
				t.Errorf("the error is %v, want one that wraps %v", err, testCase.sentinel)
			}
			if !strings.Contains(err.Error(), "full refresh") {
				t.Errorf("the error %q does not ask for a full refresh", err)
			}
			for _, name := range cdcAndCountsTables {
				if rows, _ := lake.rows(name); !maps.Equal(rows, tables[name]) {
					t.Errorf("the refused run changed table %s from %v to %v", name, tables[name], rows)
				}
			}

			if keys := listKeys(t, bucket, commitsDir); keys[len(keys)-1] != commitKey {
				t.Errorf("the refused run committed %s", keys[len(keys)-1])
			}

			refreshed := New(testOpts(lake.ckpt)...)
			if err := refreshed.Add(cdcAndCounts(lake), Triggered(), FullRefresh()); err != nil {
				t.Fatal(err)
			}
			if err := refreshed.Run(t.Context()); err != nil {
				t.Fatalf("the full refresh the error asks for failed: %v", err)
			}
			sameAs(t, lake, cdcAndCounts, cdcAndCountsTables...)
			lake.drop(`{"id":3,"name":"dan","seq":2}`)
			lake.mustRun(cdcAndCounts(lake))
			sameAs(t, lake, cdcAndCounts, cdcAndCountsTables...)
		})
	}
}

// usersSnapshot returns the full snapshot of the AUTO CDC table users of
// the pipeline kept, from the manifest or its file; with content set, it
// replaces it first.
func usersSnapshot(t *testing.T, lake *lake, content []byte) []byte {
	t.Helper()
	find := func(manifest *stateManifest) (*nodeRef, int) {
		for index := range manifest.Nodes {
			if node := &manifest.Nodes[index]; node.Table == "users" && len(node.Files) == 1 {
				return &node.Files[0], node.ID
			}
		}
		t.Fatal("no users node with a full snapshot alone")
		return nil, 0
	}
	bucket := ckptBucket(t, lake.ckpt, "kept")
	file, id := find(latestManifest(t, lake.ckpt, "kept"))
	if file.Data == nil {
		key := nodeKey(file.Epoch, id)
		if content != nil {
			if err := bucket.Put(t.Context(), key, bytes.NewReader(content)); err != nil {
				t.Fatal(err)
			}
		}
		return readKey(t, bucket, key)
	}
	if content != nil { // a small snapshot rides in the manifest
		editCommit(t, lake, "kept", func(manifest *stateManifest) {
			inline, _ := find(manifest)
			inline.Data = content
		})
		return content
	}
	return file.Data
}

// TestRefusedStateIsLeftForItsOwnBuild: once the build that can read the
// state is back, it goes on from where it was, with no refresh.
func TestRefusedStateIsLeftForItsOwnBuild(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"name":"ada","seq":1}`, `{"id":2,"name":"bob","seq":1}`)
	lake.mustRun(cdcAndCounts(lake))
	own := usersSnapshot(t, lake, nil)
	other := bytes.Clone(own)
	other[1] = 99
	usersSnapshot(t, lake, other)
	lake.drop(`{"id":2,"name":"cleo","seq":2}`)
	for range 2 {
		if _, err := lake.run(cdcAndCounts(lake)); !errors.Is(err, dataflow.ErrStateFormat) {
			t.Fatalf("the run over another build's state gave %v, want ErrStateFormat", err)
		}
	}
	if now := usersSnapshot(t, lake, nil); !bytes.Equal(now, other) {
		t.Fatal("the refused run rewrote the state")
	}
	usersSnapshot(t, lake, own)
	engine := lake.mustRun(cdcAndCounts(lake))
	for name, decision := range decisions(t, engine, "kept") {
		if decision != DecisionUnchanged {
			t.Errorf("table %s: decision %s, want unchanged", name, decision)
		}
	}
	sameAs(t, lake, cdcAndCounts, cdcAndCountsTables...)
}
