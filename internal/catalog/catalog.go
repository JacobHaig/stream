// Package catalog is a three-level namespace over the tables of a lake:
// catalog.schema.table, as in Unity Catalog.
//
// A catalog is one lake (the storage root of a project). A schema is the
// pipeline that owns a table. The catalog records per table what the table
// log cannot say — the owner pipeline, the table type, the format, the
// lineage and a comment — in plain JSON under the lake:
//
//	<lake>/_catalog/_catalog.json          the catalog: name and comment
//	<lake>/_catalog/<schema>/_schema.json  a schema: comment, owner pipeline
//	<lake>/_catalog/<schema>/<table>.json  a table descriptor
//
// Everything else — the columns, the schema history, the versions, the row
// count and the size — is read from the table itself through package table,
// so the catalog does not depend on the on-disk format of a table and never
// holds a stale copy of it.
//
// The files are the whole catalog: a process that can read the lake can read
// the catalog without the engine, the SQL or a running service.
package catalog

import (
	"strings"
	"time"
)

// Defaults and well-known names.
const (
	// DefaultCatalog is the name of the catalog of a lake whose
	// _catalog.json does not name one.
	DefaultCatalog = "main"
	// DefaultSchema holds the tables found in a lake that no pipeline
	// claims.
	DefaultSchema = "default"
	// FormatStream is this repo's own table format (package table). The
	// format is recorded per table and never assumed, so a lake can hold
	// tables of more than one format.
	FormatStream = "stream"
	// Dir is the catalog folder inside a lake.
	Dir = "_catalog"
)

// Table types. They are the kinds of package observe, plus TypeTable for a
// table that was found in the lake with no pipeline to say what it is.
const (
	TypeStreamingTable   = "streaming_table"
	TypeMaterializedView = "materialized_view"
	TypeAutoCDC          = "auto_cdc"
	TypeAutoCDCHistory   = "auto_cdc_history"
	TypeView             = "view"
	TypeTable            = "table"
)

// Ref is a three-level name.
type Ref struct {
	Catalog string `json:"catalog"`
	Schema  string `json:"schema"`
	Name    string `json:"name"`
}

// String returns "catalog.schema.table".
func (ref Ref) String() string { return ref.Catalog + "." + ref.Schema + "." + ref.Name }

// Valid reports whether every part is a valid name.
func (ref Ref) Valid() bool {
	return ValidName(ref.Catalog) && ValidName(ref.Schema) && ValidName(ref.Name)
}

// ValidName reports whether name can name a catalog, a schema or a table.
// A name holds letters, digits and _ . + - ; it does not start with '_' or
// '.', because those are the catalog's own files, and it is at most 128
// bytes, so that it is always a usable file name.
func ValidName(name string) bool {
	if name == "" || len(name) > 128 || name[0] == '_' || name[0] == '.' {
		return false
	}
	for i := 0; i < len(name); i++ {
		char := name[i]
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case char == '_' || char == '.' || char == '+' || char == '-':
		default:
			return false
		}
	}
	return true
}

// Info is <lake>/_catalog/_catalog.json: the catalog itself.
type Info struct {
	Name    string    `json:"name"`
	Comment string    `json:"comment,omitempty"`
	Updated time.Time `json:"updated,omitzero"`
}

// SchemaInfo is <lake>/_catalog/<schema>/_schema.json: one schema.
type SchemaInfo struct {
	Catalog string `json:"catalog"`
	Name    string `json:"name"`
	Comment string `json:"comment,omitempty"`
	// Pipeline is the pipeline the schema stands for, when it is one.
	Pipeline string    `json:"pipeline,omitempty"`
	Updated  time.Time `json:"updated,omitzero"`
}

// Entry is <lake>/_catalog/<schema>/<table>.json: what is known about a
// table besides its own content. Every field but Comment is written by the
// service from the pipeline that owns the table; Comment belongs to the
// user and is never overwritten.
type Entry struct {
	Catalog string `json:"catalog"`
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	// Type is one of the table types above.
	Type string `json:"type"`
	// Format is the table's storage format, FormatStream for the tables
	// this engine writes.
	Format string `json:"format"`
	// Location is where the table is stored.
	Location string `json:"location"`
	// Pipeline is the pipeline that writes the table.
	Pipeline string `json:"pipeline,omitempty"`
	// Comment describes the table. It is the user's field: edit the file.
	Comment string `json:"comment,omitempty"`
	// Columns are the table's declared columns, as the pipeline compiled
	// them. The columns of the stored table (read from its log) are
	// newer; these are what the catalog knows before the first commit.
	Columns []Column `json:"columns,omitempty"`
	// Properties are the table's properties, as the pipeline set them.
	Properties map[string]string `json:"properties,omitempty"`
	// Upstream and Downstream are what the table reads and who reads it:
	// three-level names, or "source:<name>" for an input that is not a
	// table.
	Upstream   []string `json:"upstream,omitempty"`
	Downstream []string `json:"downstream,omitempty"`
	// Updated is when the service last changed this file.
	Updated time.Time `json:"updated,omitzero"`
}

// Ref returns the table's three-level name.
func (entry Entry) Ref() Ref { return Ref{entry.Catalog, entry.Schema, entry.Name} }

// Column is one column of a schema.
type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

// SchemaVersion is one version of a table's schema.
type SchemaVersion struct {
	Version      int64     `json:"version"` // schema version, from 1
	TableVersion int64     `json:"table_version"`
	Time         time.Time `json:"time"`
	Changes      []string  `json:"changes"`
	Columns      []Column  `json:"columns"`
}

// Version is one commit of a table.
type Version struct {
	Version   int64     `json:"version"`
	Time      time.Time `json:"time"`
	Operation string    `json:"operation"` // WRITE, COMPACT or CHECKPOINT
	Writer    string    `json:"writer,omitempty"`
	Epoch     uint64    `json:"epoch,omitempty"`
	// Rows is the live rows after this version, null when the log does
	// not say; RowsAdded and RowsRemoved are what it added and removed
	// (an updated row counts once in each).
	Rows         *int64 `json:"rows"`
	RowsAdded    int64  `json:"rows_added"`
	RowsRemoved  int64  `json:"rows_removed"`
	Files        int    `json:"files"`
	FilesRemoved int    `json:"files_removed"`
	Bytes        int64  `json:"bytes"`
	DataChange   bool   `json:"data_change"`
}

// Stats is a table's size at its latest version.
type Stats struct {
	Rows       *int64     `json:"rows"` // null when the log does not say
	Bytes      int64      `json:"bytes"`
	Files      int64      `json:"files"`
	Versions   int64      `json:"versions"`
	LastCommit *time.Time `json:"last_commit"`
}

// ---- the views the API serves ----

// Tree is every catalog with its schemas and tables.
type Tree struct {
	// Lake is where the catalog's files live.
	Lake     string        `json:"lake,omitempty"`
	Catalogs []CatalogView `json:"catalogs"`
	// Error is set when part of the catalog could not be read; what could
	// be read is still listed.
	Error string `json:"error,omitempty"`
}

// CatalogView is one catalog with its schemas.
type CatalogView struct {
	Name    string       `json:"name"`
	Comment string       `json:"comment,omitempty"`
	Schemas []SchemaView `json:"schemas"`
	Tables  int          `json:"tables"`
}

// SchemaView is one schema with its tables.
type SchemaView struct {
	Catalog  string      `json:"catalog"`
	Name     string      `json:"name"`
	Comment  string      `json:"comment,omitempty"`
	Pipeline string      `json:"pipeline,omitempty"`
	Tables   []TableView `json:"tables"`
}

// TableView is one table in a list: its entry and its size.
type TableView struct {
	Entry
	Stats Stats  `json:"stats"`
	Error string `json:"error,omitempty"` // when the table could not be read
}

// Details is one table in full: GET /api/catalog/{c}/{s}/{t}.
type Details struct {
	Entry
	Columns       []Column        `json:"columns"`
	SchemaHistory []SchemaVersion `json:"schema_history"`
	Versions      []Version       `json:"versions"`
	Stats         Stats           `json:"stats"`
	Error         string          `json:"error,omitempty"`
}

// Preview is a sample of a table's rows.
type Preview struct {
	Ref
	Version   int64    `json:"version"`
	Columns   []Column `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Limit     int      `json:"limit"`
	Total     int64    `json:"total"`
	Truncated bool     `json:"truncated"`
}

// SourceRef is the upstream name of an input that is not a table.
func SourceRef(name string) string { return "source:" + name }

// TrimSource returns the source name of an upstream entry, or "" when the
// entry names a table.
func TrimSource(upstream string) string {
	source, isSource := strings.CutPrefix(upstream, "source:")
	if !isSource {
		return ""
	}
	return source
}
