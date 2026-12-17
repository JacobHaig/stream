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

	mutex   sync.Mutex
	found   []Found
	foundAt time.Time
}

// NewReader returns a reader for the lake at location. An empty location
// is allowed: the catalog is then whatever Options.Live reports, which is
// what a server that was given pipelines but no lake can show.
func NewReader(lake string, options Options) *Reader {
	if options.ScanTTL == 0 {
		options.ScanTTL = 10 * time.Second
	}
	return &Reader{store: Open(lake), opt: options}
}

// Store returns the reader's store.
func (reader *Reader) Store() *Store { return reader.store }

// scan lists the lake at most once per ScanTTL.
func (reader *Reader) scan(ctx context.Context) []Found {
	if reader.store.Lake() == "" {
		return nil
	}
	reader.mutex.Lock()
	defer reader.mutex.Unlock()
	if reader.found != nil && time.Since(reader.foundAt) < reader.opt.ScanTTL {
		return reader.found
	}
	found, err := reader.store.Scan(ctx)
	if err != nil && found == nil {
		return reader.found // keep what the last listing found
	}
	reader.found, reader.foundAt = found, time.Now()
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
func (reader *Reader) load(ctx context.Context) state {
	merged := state{info: Info{Name: DefaultCatalog}, schemas: map[string]SchemaInfo{}}
	var stored []Entry
	if reader.store.Lake() != "" {
		info, _, err := reader.store.Info(ctx)
		if err != nil {
			merged.err = err
		} else {
			merged.info = info
		}
		schemas, entries, err := reader.store.Read(ctx)
		merged.err = errors.Join(merged.err, err)
		for _, schemaInfo := range schemas {
			merged.schemas[schemaInfo.Name] = schemaInfo
		}
		stored = entries
	}
	byRef := map[Ref]int{}
	byLoc := map[string]int{}
	add := func(entry Entry) {
		entry.Catalog = cmp.Or(entry.Catalog, merged.info.Name)
		entry.Schema = cmp.Or(entry.Schema, DefaultSchema)
		entry.Type = cmp.Or(entry.Type, TypeTable)
		entry.Format = cmp.Or(entry.Format, FormatStream)
		index, ok := byRef[entry.Ref()]
		if !ok && entry.Location != "" {
			index, ok = byLoc[LocationKey(entry.Location)]
		}
		if ok {
			merged.tables[index] = merge(merged.tables[index], entry)
		} else {
			merged.tables = append(merged.tables, entry)
			index = len(merged.tables) - 1
		}
		byRef[merged.tables[index].Ref()] = index
		if loc := merged.tables[index].Location; loc != "" {
			byLoc[LocationKey(loc)] = index
		}
	}
	for _, entry := range stored {
		add(entry)
	}
	if reader.opt.Live != nil {
		for _, entry := range reader.opt.Live() {
			add(entry)
		}
	}
	for _, found := range reader.scan(ctx) {
		if _, ok := byLoc[LocationKey(found.Location)]; ok {
			continue
		}
		add(Entry{Catalog: merged.info.Name, Schema: DefaultSchema, Name: found.Name,
			Type: TypeTable, Format: FormatStream, Location: found.Location})
	}
	slices.SortFunc(merged.tables, func(left, right Entry) int {
		return cmp.Or(cmp.Compare(left.Catalog, right.Catalog), cmp.Compare(left.Schema, right.Schema), cmp.Compare(left.Name, right.Name))
	})
	return merged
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
func (reader *Reader) Entries(ctx context.Context) ([]Entry, error) {
	merged := reader.load(ctx)
	return merged.tables, merged.err
}

// Tree returns every catalog with its schemas and tables. A table that
// cannot be read keeps its place, with its error.
func (reader *Reader) Tree(ctx context.Context) (Tree, error) {
	merged := reader.load(ctx)
	out := Tree{Lake: reader.store.Lake(), Catalogs: []CatalogView{}}
	for _, entry := range merged.tables {
		catalogView := lastOrNew(&out.Catalogs, entry.Catalog, func(view *CatalogView) string { return view.Name },
			func() CatalogView {
				name, comment := entry.Catalog, ""
				if name == merged.info.Name {
					comment = merged.info.Comment
				}
				return CatalogView{Name: name, Comment: comment, Schemas: []SchemaView{}}
			})
		schemaView := lastOrNew(&catalogView.Schemas, entry.Schema, func(view *SchemaView) string { return view.Name }, func() SchemaView {
			schemaInfo := merged.schemas[entry.Schema]
			return SchemaView{Catalog: entry.Catalog, Name: entry.Schema, Comment: schemaInfo.Comment,
				Pipeline: cmp.Or(schemaInfo.Pipeline, entry.Pipeline), Tables: []TableView{}}
		})
		tableView := TableView{Entry: entry}
		if tableStats, err := reader.stats(ctx, entry.Location); err != nil {
			tableView.Error = err.Error()
		} else {
			tableView.Stats = tableStats
		}
		schemaView.Tables = append(schemaView.Tables, tableView)
		catalogView.Tables++
	}
	return out, merged.err
}

// lastOrNew returns the last element of list when its key is name, else
// appends one made by create. It works on the slice in place, so the
// caller can change the returned element.
func lastOrNew[T any](list *[]T, name string, key func(*T) string, create func() T) *T {
	if count := len(*list); count > 0 && key(&(*list)[count-1]) == name {
		return &(*list)[count-1]
	}
	*list = append(*list, create())
	return &(*list)[len(*list)-1]
}

// Catalog returns one catalog with its schemas.
func (reader *Reader) Catalog(ctx context.Context, name string) (CatalogView, error) {
	tree, err := reader.Tree(ctx)
	for _, catalogView := range tree.Catalogs {
		if catalogView.Name == name {
			return catalogView, err
		}
	}
	return CatalogView{}, fmt.Errorf("catalog %s: %w", name, ErrNotFound)
}

// Schema returns one schema with its tables.
func (reader *Reader) Schema(ctx context.Context, catalog, schema string) (SchemaView, error) {
	catalogView, err := reader.Catalog(ctx, catalog)
	if err != nil {
		return SchemaView{}, err
	}
	for _, schemaView := range catalogView.Schemas {
		if schemaView.Name == schema {
			return schemaView, err
		}
	}
	return SchemaView{}, fmt.Errorf("schema %s.%s: %w", catalog, schema, ErrNotFound)
}

// Entry returns one table's entry.
func (reader *Reader) Entry(ctx context.Context, ref Ref) (Entry, error) {
	merged := reader.load(ctx)
	for _, entry := range merged.tables {
		if entry.Ref() == ref {
			return entry, nil
		}
	}
	return Entry{}, fmt.Errorf("table %s: %w", ref, ErrNotFound)
}

// Table returns one table in full: its entry, columns, schema history,
// versions and size. A table whose log cannot be read is returned with
// Error set, so the page can still show what the catalog knows.
func (reader *Reader) Table(ctx context.Context, ref Ref) (Details, error) {
	entry, err := reader.Entry(ctx, ref)
	if err != nil {
		return Details{}, err
	}
	details := Details{Entry: entry, Columns: entry.Columns, SchemaHistory: []SchemaVersion{}, Versions: []Version{}}
	if details.Columns == nil {
		details.Columns = []Column{}
	}
	if entry.Location == "" {
		return details, nil
	}
	stats, commits, err := TableStats(ctx, entry.Location)
	if err != nil {
		details.Error = err.Error()
		return details, nil
	}
	details.Stats = stats
	for i := len(commits) - 1; i >= 0 && len(details.Versions) < maxVersions; i-- {
		details.Versions = append(details.Versions, version(commits[i]))
	}
	hist, err := table.SchemaHistory(ctx, entry.Location)
	if err != nil {
		details.Error = err.Error()
		return details, nil
	}
	for _, record := range hist {
		schemaVersion := SchemaVersion{Version: record.SchemaVersion, TableVersion: record.Version, Time: record.Timestamp,
			Columns: Columns(record.Schema), Changes: []string{}}
		for _, change := range record.Changes {
			schemaVersion.Changes = append(schemaVersion.Changes, change.String())
		}
		if record.SchemaVersion == 1 {
			schemaVersion.Changes = []string{"initial schema: " + strings.Join(names(schemaVersion.Columns), ", ")}
		}
		details.SchemaHistory = append(details.SchemaHistory, schemaVersion)
	}
	if count := len(hist); count > 0 {
		details.Columns = Columns(hist[count-1].Schema)
	}
	return details, nil
}

// maxVersions is how many of a table's latest versions Table returns.
const maxVersions = 100

// Preview returns up to limit rows of a table's current contents.
func (reader *Reader) Preview(ctx context.Context, ref Ref, limit int) (Preview, error) {
	entry, err := reader.Entry(ctx, ref)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Ref: ref, Columns: []Column{}, Rows: [][]any{}, Limit: limit}
	if entry.Location == "" {
		return out, nil
	}
	snapshot, err := table.Read(ctx, entry.Location, table.Limit(limit))
	if err != nil {
		return Preview{}, fmt.Errorf("cannot preview %s: %w", ref, err)
	}
	out.Version, out.Columns, out.Total = snapshot.Version, Columns(snapshot.Schema), snapshot.Total
	width := snapshot.Schema.Len()
	var buf []byte
	for rowValue, weight := range snapshot.Rows.Rows() {
		for n := int64(0); n < weight && len(out.Rows) < limit; n++ {
			cells := make([]any, width)
			for i := range width {
				buf = rowValue.Get(i).AppendJSON(buf[:0])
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
func (reader *Reader) stats(ctx context.Context, location string) (Stats, error) {
	if location == "" {
		return Stats{}, nil
	}
	if reader.opt.Stats != nil {
		cached, found := reader.opt.Stats(ctx, location)
		if !found {
			return Stats{}, fmt.Errorf("cannot read the table at %s", location)
		}
		return cached, nil
	}
	tableStats, _, err := TableStats(ctx, location)
	return tableStats, err
}

// TableStats returns the size of the table at location and its commits.
func TableStats(ctx context.Context, location string) (Stats, []table.Commit, error) {
	commits, err := table.Log(ctx, location)
	if err != nil {
		return Stats{}, nil, err
	}
	live := map[string]int64{}
	var stats Stats
	for _, commit := range commits {
		for _, path := range commit.Removes {
			delete(live, path)
		}
		for _, added := range commit.Adds {
			live[added.Path] = added.Bytes
		}
		commitTime := commit.Timestamp
		stats.LastCommit, stats.Versions, stats.Rows = &commitTime, commit.Version, commit.Rows
	}
	for _, fileBytes := range live {
		stats.Files++
		stats.Bytes += fileBytes
	}
	return stats, commits, nil
}

// version converts one commit.
func version(commit table.Commit) Version {
	out := Version{Version: commit.Version, Time: commit.Timestamp, Operation: "WRITE", Epoch: commit.Epoch,
		Files: len(commit.Adds), FilesRemoved: len(commit.Removes), DataChange: commit.DataChange,
		Rows: commit.Rows, RowsAdded: commit.RowsAdded, RowsRemoved: commit.RowsRemoved}
	switch {
	case commit.Writer == nil:
		out.Operation = "COMPACT"
	case commit.Checkpoint:
		out.Operation = "CHECKPOINT"
	}
	if commit.Writer != nil {
		out.Writer = commit.Writer.String()
	}
	for _, added := range commit.Adds {
		out.Bytes += added.Bytes
	}
	return out
}

// Columns describes a schema's columns.
func Columns(schema *row.Schema) []Column {
	out := []Column{}
	for _, column := range schema.Columns() {
		out = append(out, Column{Name: column.Name, Type: column.Kind.String(), Nullable: column.Nullable})
	}
	return out
}

func names(cols []Column) []string {
	out := make([]string, len(cols))
	for i, column := range cols {
		out[i] = column.Name
	}
	return out
}
