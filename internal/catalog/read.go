package catalog

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

// ErrNotFound is returned for a catalog, schema or table the catalog does
// not hold.
var ErrNotFound = errors.New("not found")

// Options configure a Reader.
type Options struct {
	// Live returns the tables of a running service. They are fresher than
	// the files, so they win, except for the user's comment. Nil: the
	// files alone.
	Live func() []Entry
	// Stats returns a table's size. A service passes its own cache here;
	// nil reads the table log on every call.
	Stats func(ctx context.Context, location string) (Stats, bool)
	// ScanTTL is how long one listing of the lake is reused. Default 10s.
	ScanTTL time.Duration
}

// Reader serves the catalog of one lake. It is safe for concurrent use.
type Reader struct {
	store *Store
	opt   Options

	mu      sync.Mutex
	found   []Found
	foundAt time.Time
}

// NewReader returns a reader for the lake at location. An empty location
// is allowed: the catalog is then whatever Options.Live reports, which is
// what a server that was given pipelines but no lake can show.
func NewReader(lake string, o Options) *Reader {
	if o.ScanTTL == 0 {
		o.ScanTTL = 10 * time.Second
	}
	return &Reader{store: Open(lake), opt: o}
}

// Store returns the reader's store.
func (r *Reader) Store() *Store { return r.store }

// scan lists the lake at most once per ScanTTL.
func (r *Reader) scan(ctx context.Context) []Found {
	if r.store.Lake() == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.found != nil && time.Since(r.foundAt) < r.opt.ScanTTL {
		return r.found
	}
	found, err := r.store.Scan(ctx)
	if err != nil && found == nil {
		return r.found // keep what the last listing found
	}
	r.found, r.foundAt = found, time.Now()
	return found
}

// state is the catalog's tables, merged from the three sources.
type state struct {
	info    Info
	schemas map[string]SchemaInfo // by schema name
	tables  []Entry               // sorted by catalog, schema, name
	err     error                 // a source that could not be read
}

// load merges the stored descriptors, the live pipelines and the lake.
func (r *Reader) load(ctx context.Context) state {
	st := state{info: Info{Name: DefaultCatalog}, schemas: map[string]SchemaInfo{}}
	var stored []Entry
	if r.store.Lake() != "" {
		info, _, err := r.store.Info(ctx)
		if err != nil {
			st.err = err
		} else {
			st.info = info
		}
		schemas, entries, err := r.store.Read(ctx)
		st.err = errors.Join(st.err, err)
		for _, s := range schemas {
			st.schemas[s.Name] = s
		}
		stored = entries
	}
	byRef := map[Ref]int{}
	byLoc := map[string]int{}
	add := func(e Entry) {
		e.Catalog = cmp.Or(e.Catalog, st.info.Name)
		e.Schema = cmp.Or(e.Schema, DefaultSchema)
		e.Type = cmp.Or(e.Type, TypeTable)
		e.Format = cmp.Or(e.Format, FormatStream)
		at, ok := byRef[e.Ref()]
		if !ok && e.Location != "" {
			at, ok = byLoc[LocationKey(e.Location)]
		}
		if ok {
			st.tables[at] = merge(st.tables[at], e)
		} else {
			st.tables = append(st.tables, e)
			at = len(st.tables) - 1
		}
		byRef[st.tables[at].Ref()] = at
		if loc := st.tables[at].Location; loc != "" {
			byLoc[LocationKey(loc)] = at
		}
	}
	for _, e := range stored {
		add(e)
	}
	if r.opt.Live != nil {
		for _, e := range r.opt.Live() {
			add(e)
		}
	}
	for _, f := range r.scan(ctx) {
		if _, ok := byLoc[LocationKey(f.Location)]; ok {
			continue
		}
		add(Entry{Catalog: st.info.Name, Schema: DefaultSchema, Name: f.Name,
			Type: TypeTable, Format: FormatStream, Location: f.Location})
	}
	slices.SortFunc(st.tables, func(a, b Entry) int {
		return cmp.Or(cmp.Compare(a.Catalog, b.Catalog), cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	return st
}

// merge returns the entry of a table known from the files (old) and from
// the running service (new). The service wins, except for the comment,
// which is the user's.
func merge(old, cur Entry) Entry {
	out := cur
	out.Comment = cmp.Or(cur.Comment, old.Comment)
	out.Location = cmp.Or(cur.Location, old.Location)
	out.Pipeline = cmp.Or(cur.Pipeline, old.Pipeline)
	if cur.Type == TypeTable {
		out.Type = old.Type
	}
	if len(cur.Columns) == 0 {
		out.Columns = old.Columns
	}
	if len(cur.Upstream) == 0 {
		out.Upstream = old.Upstream
	}
	if len(cur.Downstream) == 0 {
		out.Downstream = old.Downstream
	}
	if len(cur.Properties) == 0 {
		out.Properties = old.Properties
	}
	if cur.Updated.IsZero() {
		out.Updated = old.Updated
	}
	return out
}

// Entries returns every table of the catalog, merged from the files, the
// running service and the lake.
func (r *Reader) Entries(ctx context.Context) ([]Entry, error) {
	st := r.load(ctx)
	return st.tables, st.err
}

// Tree returns every catalog with its schemas and tables. A table that
// cannot be read keeps its place, with its error.
func (r *Reader) Tree(ctx context.Context) (Tree, error) {
	st := r.load(ctx)
	out := Tree{Lake: r.store.Lake(), Catalogs: []CatalogView{}}
	for _, e := range st.tables {
		cv := lastOrNew(&out.Catalogs, e.Catalog, func(c *CatalogView) string { return c.Name },
			func() CatalogView {
				name, comment := e.Catalog, ""
				if name == st.info.Name {
					comment = st.info.Comment
				}
				return CatalogView{Name: name, Comment: comment, Schemas: []SchemaView{}}
			})
		sv := lastOrNew(&cv.Schemas, e.Schema, func(s *SchemaView) string { return s.Name }, func() SchemaView {
			si := st.schemas[e.Schema]
			return SchemaView{Catalog: e.Catalog, Name: e.Schema, Comment: si.Comment,
				Pipeline: cmp.Or(si.Pipeline, e.Pipeline), Tables: []TableView{}}
		})
		tv := TableView{Entry: e}
		if s, err := r.stats(ctx, e.Location); err != nil {
			tv.Error = err.Error()
		} else {
			tv.Stats = s
		}
		sv.Tables = append(sv.Tables, tv)
		cv.Tables++
	}
	return out, st.err
}

// lastOrNew returns the last element of list when its key is name, else
// appends one made by mk. It works on the slice in place, so the caller
// can change the returned element.
func lastOrNew[T any](list *[]T, name string, key func(*T) string, mk func() T) *T {
	if n := len(*list); n > 0 && key(&(*list)[n-1]) == name {
		return &(*list)[n-1]
	}
	*list = append(*list, mk())
	return &(*list)[len(*list)-1]
}

// Catalog returns one catalog with its schemas.
func (r *Reader) Catalog(ctx context.Context, name string) (CatalogView, error) {
	tree, err := r.Tree(ctx)
	for _, c := range tree.Catalogs {
		if c.Name == name {
			return c, err
		}
	}
	return CatalogView{}, fmt.Errorf("catalog %s: %w", name, ErrNotFound)
}

// Schema returns one schema with its tables.
func (r *Reader) Schema(ctx context.Context, catalog, schema string) (SchemaView, error) {
	c, err := r.Catalog(ctx, catalog)
	if err != nil {
		return SchemaView{}, err
	}
	for _, s := range c.Schemas {
		if s.Name == schema {
			return s, err
		}
	}
	return SchemaView{}, fmt.Errorf("schema %s.%s: %w", catalog, schema, ErrNotFound)
}

// Entry returns one table's entry.
func (r *Reader) Entry(ctx context.Context, ref Ref) (Entry, error) {
	st := r.load(ctx)
	for _, e := range st.tables {
		if e.Ref() == ref {
			return e, nil
		}
	}
	return Entry{}, fmt.Errorf("table %s: %w", ref, ErrNotFound)
}

// Table returns one table in full: its entry, columns, schema history,
// versions and size. A table whose log cannot be read is returned with
// Error set, so the page can still show what the catalog knows.
func (r *Reader) Table(ctx context.Context, ref Ref) (Details, error) {
	e, err := r.Entry(ctx, ref)
	if err != nil {
		return Details{}, err
	}
	d := Details{Entry: e, Columns: e.Columns, SchemaHistory: []SchemaVersion{}, Versions: []Version{}}
	if d.Columns == nil {
		d.Columns = []Column{}
	}
	if e.Location == "" {
		return d, nil
	}
	stats, commits, err := TableStats(ctx, e.Location)
	if err != nil {
		d.Error = err.Error()
		return d, nil
	}
	d.Stats = stats
	for i := len(commits) - 1; i >= 0 && len(d.Versions) < maxVersions; i-- {
		d.Versions = append(d.Versions, version(commits[i]))
	}
	hist, err := table.SchemaHistory(ctx, e.Location)
	if err != nil {
		d.Error = err.Error()
		return d, nil
	}
	for _, h := range hist {
		sv := SchemaVersion{Version: h.SchemaVersion, TableVersion: h.Version, Time: h.Timestamp,
			Columns: Columns(h.Schema), Changes: []string{}}
		for _, c := range h.Changes {
			sv.Changes = append(sv.Changes, c.String())
		}
		if h.SchemaVersion == 1 {
			sv.Changes = []string{"initial schema: " + strings.Join(names(sv.Columns), ", ")}
		}
		d.SchemaHistory = append(d.SchemaHistory, sv)
	}
	if n := len(hist); n > 0 {
		d.Columns = Columns(hist[n-1].Schema)
	}
	return d, nil
}

// maxVersions is how many of a table's latest versions Table returns.
const maxVersions = 100

// Preview returns up to limit rows of a table's current contents.
func (r *Reader) Preview(ctx context.Context, ref Ref, limit int) (Preview, error) {
	e, err := r.Entry(ctx, ref)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Ref: ref, Columns: []Column{}, Rows: [][]any{}, Limit: limit}
	if e.Location == "" {
		return out, nil
	}
	schema, version, batch, total, err := table.RowPreview(ctx, e.Location, limit)
	if err != nil {
		return Preview{}, fmt.Errorf("cannot preview %s: %w", ref, err)
	}
	out.Version, out.Columns, out.Total = version, Columns(schema), total
	width := schema.Len()
	var buf []byte
	for rw, weight := range batch.Rows() {
		for n := int64(0); n < weight && len(out.Rows) < limit; n++ {
			cells := make([]any, width)
			for i := range width {
				buf = rw.Get(i).AppendJSON(buf[:0])
				cells[i] = json.RawMessage(slices.Clone(buf))
			}
			out.Rows = append(out.Rows, cells)
		}
	}
	out.Truncated = out.Total > int64(len(out.Rows))
	return out, nil
}

// stats returns a table's size through the caller's cache when it gave
// one.
func (r *Reader) stats(ctx context.Context, location string) (Stats, error) {
	if location == "" {
		return Stats{}, nil
	}
	if r.opt.Stats != nil {
		s, ok := r.opt.Stats(ctx, location)
		if !ok {
			return Stats{}, fmt.Errorf("cannot read the table at %s", location)
		}
		return s, nil
	}
	s, _, err := TableStats(ctx, location)
	return s, err
}

// TableStats returns the size of the table at location and its commits.
func TableStats(ctx context.Context, location string) (Stats, []table.Commit, error) {
	commits, err := table.Log(ctx, location)
	if err != nil {
		return Stats{}, nil, err
	}
	live := map[string]int64{}
	var st Stats
	for _, c := range commits {
		for _, p := range c.Removes {
			delete(live, p)
		}
		for _, a := range c.Adds {
			live[a.Path] = a.Bytes
		}
		t := c.Timestamp
		st.LastCommit, st.Versions, st.Rows = &t, c.Version, c.Rows
	}
	for _, b := range live {
		st.Files++
		st.Bytes += b
	}
	return st, commits, nil
}

// version converts one commit.
func version(c table.Commit) Version {
	v := Version{Version: c.Version, Time: c.Timestamp, Operation: "WRITE", Epoch: c.Epoch,
		Files: len(c.Adds), FilesRemoved: len(c.Removes), DataChange: c.DataChange,
		Rows: c.Rows, RowsAdded: c.RowsAdded, RowsRemoved: c.RowsRemoved}
	switch {
	case c.Writer == nil:
		v.Operation = "COMPACT"
	case c.Checkpoint:
		v.Operation = "CHECKPOINT"
	}
	if c.Writer != nil {
		v.Writer = c.Writer.String()
	}
	for _, a := range c.Adds {
		v.Bytes += a.Bytes
	}
	return v
}

// Columns describes a schema's columns.
func Columns(s *row.Schema) []Column {
	out := []Column{}
	for _, c := range s.Columns() {
		out = append(out, Column{Name: c.Name, Type: c.Kind.String(), Nullable: c.Nullable})
	}
	return out
}

func names(cols []Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}
