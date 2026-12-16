package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Snapshots live beside the catalog, under
// <lake>/_catalog/_lineage/<schema>/<table>/.
//
// One file per definition fingerprint holds the static lineage of the table
// under that definition, and current.json names the one in force. A
// definition change therefore writes a new file and leaves the old one
// where it was, so the lineage of a version written under the old
// definition is still readable while that version is.
//
// The folder starts with an underscore, which is what the catalog's own
// reader skips, so these files are invisible to it and a lake written by an
// older build reads exactly as before.
const (
	catalogDir  = "_catalog"
	lineageDir  = "_lineage"
	currentFile = "current.json"
)

// Current names the snapshot in force for a table.
type Current struct {
	DefinitionFingerprint string    `json:"definition_fingerprint"`
	Updated               time.Time `json:"updated,omitzero"`
}

// Store reads and writes the lineage snapshots of one lake.
type Store struct {
	lake string
}

// Open returns the lineage store of the lake at location. It does no I/O.
func Open(lake string) *Store { return &Store{lake: lake} }

// Lake returns the lake location.
func (store *Store) Lake() string { return store.lake }

func tableDir(schema, name string) string {
	return catalogDir + "/" + lineageDir + "/" + schema + "/" + name + "/"
}

func snapshotKey(schema, name, fingerprint string) string {
	return tableDir(schema, name) + fingerprint + ".json"
}

func (store *Store) bucket(ctx context.Context) (storage.Bucket, error) {
	if store.lake == "" {
		return nil, errors.New("lineage: no lake to read")
	}
	bucket, err := storage.Open(ctx, store.lake)
	if err != nil {
		return nil, fmt.Errorf("lineage %s: %w", store.lake, err)
	}
	return bucket, nil
}

// Write stores a table's static lineage under its fingerprint and makes it
// the current one. It reports whether anything was written: a snapshot
// whose bytes are already there is left alone, so writing the same plan
// again costs one read per table.
func (store *Store) Write(ctx context.Context, table Table) (bool, error) {
	if table.Schema == "" || table.Name == "" {
		return false, fmt.Errorf("lineage: a snapshot needs a schema and a table name")
	}
	if table.DefinitionFingerprint == "" {
		return false, fmt.Errorf("lineage: table %s.%s has no fingerprint to key its snapshot by", table.Schema, table.Name)
	}
	bucket, err := store.bucket(ctx)
	if err != nil {
		return false, err
	}
	wrote, err := putJSON(ctx, bucket, snapshotKey(table.Schema, table.Name, table.DefinitionFingerprint), table)
	if err != nil {
		return false, err
	}
	current, found, err := getJSON[Current](ctx, bucket, tableDir(table.Schema, table.Name)+currentFile)
	if err != nil {
		return wrote, err
	}
	if found && current.DefinitionFingerprint == table.DefinitionFingerprint {
		return wrote, nil
	}
	pointed, err := putJSON(ctx, bucket, tableDir(table.Schema, table.Name)+currentFile,
		Current{DefinitionFingerprint: table.DefinitionFingerprint, Updated: time.Now().UTC()})
	return wrote || pointed, err
}

// Read returns one table's snapshot. An empty fingerprint reads the one in
// force. It returns false when the lake holds no such snapshot.
func (store *Store) Read(ctx context.Context, schema, name, fingerprint string) (*Table, bool, error) {
	bucket, err := store.bucket(ctx)
	if err != nil {
		return nil, false, err
	}
	if fingerprint == "" {
		current, found, err := getJSON[Current](ctx, bucket, tableDir(schema, name)+currentFile)
		if err != nil || !found {
			return nil, false, err
		}
		fingerprint = current.DefinitionFingerprint
	}
	table, found, err := getJSON[Table](ctx, bucket, snapshotKey(schema, name, fingerprint))
	if err != nil || !found {
		return nil, false, err
	}
	return &table, true, nil
}

// Fingerprints returns the definitions a table has snapshots for, sorted.
func (store *Store) Fingerprints(ctx context.Context, schema, name string) ([]string, error) {
	bucket, err := store.bucket(ctx)
	if err != nil {
		return nil, err
	}
	prefix := tableDir(schema, name)
	var out []string
	for info, err := range bucket.List(ctx, prefix) {
		if err != nil {
			return nil, fmt.Errorf("lineage: list %s: %w", prefix, err)
		}
		file, inside := strings.CutPrefix(info.Key, prefix)
		if !inside || file == currentFile || !strings.HasSuffix(file, ".json") {
			continue
		}
		out = append(out, strings.TrimSuffix(file, ".json"))
	}
	slices.Sort(out)
	return out, nil
}

// Graph returns the lineage of every table the lake has a current snapshot
// for. A snapshot that cannot be read is reported, and the rest are still
// returned.
func (store *Store) Graph(ctx context.Context) (*Graph, error) {
	bucket, err := store.bucket(ctx)
	if err != nil {
		return nil, err
	}
	prefix := catalogDir + "/" + lineageDir + "/"
	graph := &Graph{}
	var bad []error
	for info, err := range bucket.List(ctx, prefix) {
		if err != nil {
			return graph, fmt.Errorf("lineage: list %s: %w", prefix, err)
		}
		rest, inside := strings.CutPrefix(info.Key, prefix)
		parts := strings.Split(rest, "/")
		if !inside || len(parts) != 3 || parts[2] != currentFile {
			continue
		}
		table, found, err := store.Read(ctx, parts[0], parts[1], "")
		if err != nil {
			bad = append(bad, err)
			continue
		}
		if found {
			graph.Add(*table)
		}
	}
	return graph, errors.Join(bad...)
}

// putJSON stores value as indented JSON, so a person can read the file, and
// leaves an object whose bytes are already right alone.
func putJSON(ctx context.Context, bucket storage.Bucket, key string, value any) (bool, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return false, fmt.Errorf("lineage: encode %s: %w", key, err)
	}
	data = append(data, '\n')
	if old, err := bucket.Open(ctx, key); err == nil {
		current, readErr := io.ReadAll(old)
		old.Close()
		if readErr == nil && bytes.Equal(current, data) {
			return false, nil
		}
	}
	if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
		return false, fmt.Errorf("lineage: write %s: %w", key, err)
	}
	return true, nil
}

// getJSON decodes the object at key. It returns false when there is none.
func getJSON[T any](ctx context.Context, bucket storage.Bucket, key string) (T, bool, error) {
	var value T
	reader, err := bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return value, false, nil
	}
	if err != nil {
		return value, false, err
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return value, false, fmt.Errorf("lineage: read %s: %w", key, err)
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return value, false, fmt.Errorf("lineage: %s: %w", key, err)
	}
	return value, true, nil
}
