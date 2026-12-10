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
func (s *Store) Lake() string { return s.lake }

// Keys inside the lake.
const (
	infoKey   = Dir + "/_catalog.json"
	schemaDoc = "_schema.json"
)

func entryKey(schema, name string) string { return Dir + "/" + schema + "/" + name + ".json" }
func schemaKey(schema string) string      { return Dir + "/" + schema + "/" + schemaDoc }

func (s *Store) bucket(ctx context.Context) (storage.Bucket, error) {
	b, err := storage.Open(ctx, s.lake)
	if err != nil {
		return nil, fmt.Errorf("catalog %s: %w", s.lake, err)
	}
	return b, nil
}

// readJSON decodes the object at key into v. It returns false when there
// is no such object.
func readJSON(ctx context.Context, b storage.Bucket, key string, v any) (bool, error) {
	rc, err := b.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return false, fmt.Errorf("catalog: read %s: %w", key, err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return false, fmt.Errorf("catalog: %s: %w", key, err)
	}
	return true, nil
}

// writeJSON stores v at key as indented JSON, so a person can read and
// edit the file. It reports whether it wrote: an object whose bytes are
// already there is left alone.
func writeJSON(ctx context.Context, b storage.Bucket, key string, v any) (bool, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return false, fmt.Errorf("catalog: encode %s: %w", key, err)
	}
	data = append(data, '\n')
	if old, err := b.Open(ctx, key); err == nil {
		cur, readErr := io.ReadAll(old)
		old.Close()
		if readErr == nil && bytes.Equal(cur, data) {
			return false, nil
		}
	}
	if err := b.Put(ctx, key, bytes.NewReader(data)); err != nil {
		return false, fmt.Errorf("catalog: write %s: %w", key, err)
	}
	return true, nil
}

// Info returns the catalog's own description, and whether the lake holds
// a _catalog.json. A lake with none has a catalog named DefaultCatalog.
func (s *Store) Info(ctx context.Context) (Info, bool, error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return Info{}, false, err
	}
	var info Info
	found, err := readJSON(ctx, b, infoKey, &info)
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
func (s *Store) Read(ctx context.Context) (schemas []SchemaInfo, entries []Entry, err error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return nil, nil, err
	}
	var bad []error
	for info, err := range b.List(ctx, Dir+"/") {
		if err != nil {
			return schemas, entries, fmt.Errorf("catalog %s: list: %w", s.lake, err)
		}
		rest, ok := strings.CutPrefix(info.Key, Dir+"/")
		if !ok || !strings.HasSuffix(rest, ".json") {
			continue
		}
		schema, file, nested := strings.Cut(rest, "/")
		if !nested || strings.Contains(file, "/") || !ValidName(schema) {
			continue // _catalog.json, or a file deeper than the layout
		}
		if file == schemaDoc {
			var si SchemaInfo
			if _, err := readJSON(ctx, b, info.Key, &si); err != nil {
				bad = append(bad, err)
				continue
			}
			si.Name, si.Catalog = schema, cmp.Or(si.Catalog, DefaultCatalog)
			schemas = append(schemas, si)
			continue
		}
		var e Entry
		if _, err := readJSON(ctx, b, info.Key, &e); err != nil {
			bad = append(bad, err)
			continue
		}
		// The file's place in the tree wins over what it says, so a file
		// that was moved or copied still names the right table.
		e.Schema = schema
		e.Name = cmp.Or(e.Name, strings.TrimSuffix(file, ".json"))
		e.Catalog = cmp.Or(e.Catalog, DefaultCatalog)
		e.Format = cmp.Or(e.Format, FormatStream)
		e.Type = cmp.Or(e.Type, TypeTable)
		entries = append(entries, e)
	}
	return schemas, entries, errors.Join(bad...)
}

// WriteInfo stores the catalog's description, unless it is already there.
func (s *Store) WriteInfo(ctx context.Context, info Info) (bool, error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, b, infoKey, info)
}

// WriteSchema stores a schema's description, unless it is already there.
func (s *Store) WriteSchema(ctx context.Context, si SchemaInfo) (bool, error) {
	if !ValidName(si.Name) {
		return false, fmt.Errorf("catalog: %q cannot name a schema", si.Name)
	}
	b, err := s.bucket(ctx)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, b, schemaKey(si.Name), si)
}

// WriteEntry stores a table descriptor, unless it is already there.
func (s *Store) WriteEntry(ctx context.Context, e Entry) (bool, error) {
	if !ValidName(e.Schema) || !ValidName(e.Name) {
		return false, fmt.Errorf("catalog: %q cannot name a table", e.Ref())
	}
	b, err := s.bucket(ctx)
	if err != nil {
		return false, err
	}
	return writeJSON(ctx, b, entryKey(e.Schema, e.Name), e)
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
func (s *Store) Scan(ctx context.Context) ([]Found, error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []Found
	for info, err := range b.List(ctx, "") {
		if err != nil {
			return out, fmt.Errorf("catalog %s: list: %w", s.lake, err)
		}
		name, rest, ok := strings.Cut(info.Key, "/")
		if !ok || seen[name] || name == "" || name[0] == '_' || name[0] == '.' {
			continue
		}
		// A table folder holds its log under _log/, which sorts before
		// data/, so the first key of a table is one of its log entries.
		if !strings.HasPrefix(rest, "_log/") {
			continue
		}
		seen[name] = true
		out = append(out, Found{Name: name, Location: joinLocation(s.lake, name)})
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
