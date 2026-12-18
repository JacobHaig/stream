package catalog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Store reads and writes the catalog files of one lake.
type Store struct {
	lake string
}

// Open returns the store of the lake at location. It does no I/O: the
// files are read when they are asked for.
func Open(lake string) *Store { return &Store{lake: lake} }

// Lake returns the lake location.
func (store *Store) Lake() string { return store.lake }

// Keys inside the lake.
const (
	infoKey   = Dir + "/_catalog.json"
	schemaDoc = "_schema.json"
)

func entryKey(schema, name string) string { return Dir + "/" + schema + "/" + name + ".json" }
func schemaKey(schema string) string      { return Dir + "/" + schema + "/" + schemaDoc }

func (store *Store) bucket(ctx context.Context, openBucket storage.Opener) (storage.Bucket, error) {
	lakeBucket, err := openBucket(ctx, store.lake)
	if err != nil {
		return nil, fmt.Errorf("catalog %s: %w", store.lake, err)
	}
	return lakeBucket, nil
}

// readJSON decodes the object at key into value. It returns false when
// there is no such object.
func readJSON(ctx context.Context, bucket storage.Bucket, key string, value any) (bool, error) {
	objectReader, err := bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer objectReader.Close()
	data, err := io.ReadAll(objectReader)
	if err != nil {
		return false, fmt.Errorf("catalog: read %s: %w", key, err)
	}
	if err := json.Unmarshal(data, value); err != nil {
		return false, fmt.Errorf("catalog: %s: %w", key, err)
	}
	return true, nil
}

// writeJSON stores value at key as indented JSON, so a person can read and
// edit the file. It reports whether it wrote: an object whose bytes are
// already there is left alone.
func writeJSON(ctx context.Context, bucket storage.Bucket, key string, value any) (bool, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return false, fmt.Errorf("catalog: encode %s: %w", key, err)
	}
	data = append(data, '\n')
	if old, err := bucket.Open(ctx, key); err == nil {
		cur, readErr := io.ReadAll(old)
		old.Close()
		if readErr == nil && bytes.Equal(cur, data) {
			return false, nil
		}
	}
	if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
		return false, fmt.Errorf("catalog: write %s: %w", key, err)
	}
	return true, nil
}

// Info returns the catalog's own description, and whether the lake holds
// a _catalog.json. A lake with none has a catalog named DefaultCatalog.
func (store *Store) Info(ctx context.Context) (Info, bool, error) {
	bucket, err := store.bucket(ctx, storage.OpenReadOnly)
	if err != nil {
		return Info{}, false, err
	}
	var info Info
	found, err := readJSON(ctx, bucket, infoKey, &info)
	if err != nil {
		return Info{}, false, err
	}
	if info.Name == "" {
		info.Name = DefaultCatalog
	}
	return info, found, nil
}

// Read returns every schema and table descriptor of the catalog. Files
// that do not parse are skipped and reported as an error next to the
// entries that did parse.
func (store *Store) Read(ctx context.Context) (schemas []SchemaInfo, entries []Entry, err error) {
	bucket, err := store.bucket(ctx, storage.OpenReadOnly)
	if err != nil {
		return nil, nil, err
	}
	var bad []error
	for info, err := range bucket.List(ctx, Dir+"/") {
		if err != nil {
			return schemas, entries, fmt.Errorf("catalog %s: list: %w", store.lake, err)
		}
		rest, inDir := strings.CutPrefix(info.Key, Dir+"/")
		if !inDir || !strings.HasSuffix(rest, ".json") {
			continue
		}
		schema, file, nested := strings.Cut(rest, "/")
		if !nested || strings.Contains(file, "/") || !ValidName(schema) {
			continue // _catalog.json, or a file deeper than the layout
		}
		if file == schemaDoc {
			var schemaInfo SchemaInfo
			if _, err := readJSON(ctx, bucket, info.Key, &schemaInfo); err != nil {
				bad = append(bad, err)
				continue
			}
			schemaInfo.Name, schemaInfo.Catalog = schema, cmp.Or(schemaInfo.Catalog, DefaultCatalog)
			schemas = append(schemas, schemaInfo)
			continue
		}
		var entry Entry
		if _, err := readJSON(ctx, bucket, info.Key, &entry); err != nil {
			bad = append(bad, err)
			continue
		}
		// The file's place in the tree wins over what it says, so a file
		// that was moved or copied still names the right table.
		entry.Schema = schema
		entry.Name = cmp.Or(entry.Name, strings.TrimSuffix(file, ".json"))
		entry.Catalog = cmp.Or(entry.Catalog, DefaultCatalog)
		entry.Format = cmp.Or(entry.Format, FormatStream)
		entry.Type = cmp.Or(entry.Type, TypeTable)
		entries = append(entries, entry)
	}
	return schemas, entries, errors.Join(bad...)
}

// WriteInfo stores the catalog's description, unless it is already there.
func (store *Store) WriteInfo(ctx context.Context, info Info) (bool, error) {
	bucket, err := store.bucket(ctx, storage.Open)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, bucket, infoKey, info)
}

// WriteSchema stores a schema's description, unless it is already there.
func (store *Store) WriteSchema(ctx context.Context, schemaInfo SchemaInfo) (bool, error) {
	if !ValidName(schemaInfo.Name) {
		return false, fmt.Errorf("catalog: %q cannot name a schema", schemaInfo.Name)
	}
	bucket, err := store.bucket(ctx, storage.Open)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, bucket, schemaKey(schemaInfo.Name), schemaInfo)
}

// WriteEntry stores a table descriptor, unless it is already there.
func (store *Store) WriteEntry(ctx context.Context, entry Entry) (bool, error) {
	if !ValidName(entry.Schema) || !ValidName(entry.Name) {
		return false, fmt.Errorf("catalog: %q cannot name a table", entry.Ref())
	}
	bucket, err := store.bucket(ctx, storage.Open)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, bucket, entryKey(entry.Schema, entry.Name), entry)
}

// Found is a table folder found in the lake.
type Found struct {
	Name     string // the folder's name
	Location string // the lake location joined with it
}

// Scan returns the tables stored in the lake: the folders directly below
// it that hold a table log. Folders whose name starts with '_' or '.' are
// skipped, so the catalog's own folder and the checkpoints are not
// mistaken for tables.
//
// It lists the lake, which can be large. Callers cache the result (see
// Reader); a table that has a descriptor needs no scan to be found.
func (store *Store) Scan(ctx context.Context) ([]Found, error) {
	bucket, err := store.bucket(ctx, storage.OpenReadOnly)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []Found
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			return out, fmt.Errorf("catalog %s: list: %w", store.lake, err)
		}
		name, rest, nested := strings.Cut(info.Key, "/")
		if !nested || seen[name] || name == "" || name[0] == '_' || name[0] == '.' {
			continue
		}
		// A table folder holds its log under _log/, which sorts before
		// data/, so the first key of a table is one of its log entries.
		if !strings.HasPrefix(rest, "_log/") {
			continue
		}
		seen[name] = true
		out = append(out, Found{Name: name, Location: joinLocation(store.lake, name)})
	}
	return out, nil
}

// joinLocation joins a lake location and a table name, keeping any query
// part of the location (storage settings) on the end.
func joinLocation(lake, name string) string {
	if lake == "" {
		return name
	}
	base, query, hasQuery := strings.Cut(lake, "?")
	out := strings.TrimRight(base, "/") + "/" + name
	if hasQuery {
		out += "?" + query
	}
	return out
}

// LocationKey is the key a location is joined on: its normalised form.
func LocationKey(location string) string { return table.NormalizeLocation(location) }
