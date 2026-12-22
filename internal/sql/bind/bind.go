package bind

import (
	"errors"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// Sources makes the sources that a query reads from outside the pipeline.
// The Go API gives the same implementation to its ReadFiles and ReadTable,
// so that both front ends make equal sources for equal arguments.
type Sources interface {
	// ReadFiles returns the source of read_files(url, options...). name is
	// the source name, which keys its offsets. Option names are lower case;
	// values are the constant's text (TRUE, 42, json, ...).
	ReadFiles(name, url string, opts map[string]string) (plan.Source, error)
	// ReadTable returns the change feed of a table that this pipeline does
	// not define, given by its location (a URL or a path).
	ReadTable(location string) (plan.Source, error)
	// ReadTableAt returns a source of the rows of the table at location at
	// one version, for FROM t AT (...).
	ReadTableAt(location string, travel At) (plan.Source, error)
	// TableChanges returns a source of the changes that the versions first
	// to last (both included) made to the table at location, for
	// table_changes('t', first, last).
	TableChanges(location string, first, last int64) (plan.Source, error)
}

// Config is what the binder needs to know besides the syntax tree.
type Config struct {
	// Sources makes read_files sources and external tables. Without it,
	// read_files and table locations are errors.
	Sources Sources
	// Funcs are Go functions callable by name, in addition to the built-in
	// functions. Names are matched without regard to case.
	Funcs map[string]*plan.Func
	// Views are named queries that SQL can read like tables; they are
	// inlined where they are used.
	Views map[string]plan.Node
	// Catalog and Schema name this pipeline in the three-level catalog
	// namespace (catalog.schema.table): the catalog of the lake it writes
	// to, and the pipeline's own name. They let a query name a table in
	// full. Both empty: a qualified name is an error.
	Catalog string
	Schema  string
	// Tables are the names of pipeline tables defined elsewhere (for
	// example, in Go). When CheckTables is set, a table name that is not
	// among them, nor defined by the bound files, nor a view or CTE, is an
	// error.
	Tables      []string
	CheckTables bool
	// Defined, when set, is called by Files for each table it binds, with
	// where the table is defined ("file.sql:3:1"), so that later errors
	// about the table can point at its definition.
	Defined func(table, at string)
	// Inputs, when set, is called by Files for each table that flows write
	// to, with a description of each input of its by-name union, in order:
	// "the table's query" or "flow <name>".
	Inputs func(table string, inputs []string)
	// SourceNames renames sources: a source that would be named by a key
	// is named by its value instead. The engine keeps a source's progress
	// under its name, so a backfill reads another place under another name
	// (ADR-0031).
	SourceNames map[string]string
}

func (c *Config) udf(name string) (*plan.Func, bool) {
	if c == nil {
		return nil, false
	}
	if f, ok := c.Funcs[name]; ok {
		return f, true
	}
	for n, f := range c.Funcs {
		if strings.EqualFold(n, name) {
			return f, true
		}
	}
	return nil, false
}

// binder holds the state of one binding call.
type binder struct {
	cfg  *Config
	file *ast.File
	errs []error

	tables map[string]bool // tables known to exist (for CheckTables)

	// itemFiles, when set, are the sources of the select items being
	// bound, one per item (SelectExpr fragments); errors in item i are
	// shown against itemFiles[i].
	itemFiles []*ast.File

	// srcCtx names the sources of table functions: <srcCtx>_files for
	// read_files, then _files2, ..., and <srcCtx>_manual for read_manual.
	srcCtx  string
	srcSeen map[string]int

	// fileHints are schema hints for read_files calls of the table being
	// bound, from its declared DECIMAL columns (see declaredDecimalHints).
	fileHints map[*ast.TableFunc]string

	// streaming names the streaming table whose query or flow is being
	// bound, empty otherwise. A streaming table cannot read an older
	// version of a table (see timeTravel).
	streaming string

	// shared holds the temporary views of the files being bound, and
	// where window functions are written.
	shared *shared
	// subqueries counts the subqueries of conditions bound so far, to
	// name each one.
	subqueries int
	scalars    map[*ast.Subquery]plan.Expr
}

func newBinder(cfg *Config, file *ast.File) *binder {
	if cfg == nil {
		cfg = &Config{}
	}
	b := &binder{cfg: cfg, file: file, tables: map[string]bool{}, srcSeen: map[string]int{}, shared: newShared(cfg)}
	for _, t := range cfg.Tables {
		b.tables[t] = true
	}
	return b
}

// pos returns pos as a plan position in the file being bound, so that
// plan.Compile errors can point at the SQL text.
func (b *binder) pos(pos ast.Pos) plan.Pos {
	if b.file == nil || !pos.IsValid() {
		return plan.Pos{}
	}
	return plan.Pos{File: b.file.Name, Line: pos.Line, Column: pos.Col}
}

// fail records an error at pos.
func (b *binder) fail(pos ast.Pos, msg, hint string) {
	b.errs = append(b.errs, b.file.Error(pos, msg, hint))
}

func (b *binder) err() error {
	if len(b.errs) == 0 {
		return nil
	}
	return errors.Join(b.errs...)
}

// fragment returns a file for a fragment of SQL given in Go, so that
// errors show the fragment with a caret.
func fragment(name, src string) *ast.File { return &ast.File{Name: name, Src: src} }

// sourceName returns a fresh name for the source of a table function, from
// the table or flow that reads it and a suffix for the function.
func (b *binder) sourceName(suffix string) string {
	base := b.srcCtx
	if base == "" {
		base = "query"
	}
	base += suffix
	b.srcSeen[base]++
	name := base
	if n := b.srcSeen[base]; n > 1 {
		name = base + itoa(n)
	}
	if renamed, ok := b.cfg.SourceNames[name]; ok {
		return renamed
	}
	return name
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var d []byte
	for ; n > 0; n /= 10 {
		d = append([]byte{byte('0' + n%10)}, d...)
	}
	return string(d)
}

// ---------------------------------------------------------------------------
// Suggestions

// Closest returns the candidate nearest to name by edit distance (ignoring
// case), if it is near enough to be a likely typo.
func Closest(name string, candidates []string) (string, bool) {
	best, bestD := "", -1
	ln := strings.ToLower(name)
	for _, c := range candidates {
		d := distance(ln, strings.ToLower(c))
		if bestD < 0 || d < bestD || d == bestD && c < best {
			best, bestD = c, d
		}
	}
	if bestD < 0 {
		return "", false
	}
	limit := 1 + len(name)/3
	if limit > 3 {
		limit = 3
	}
	return best, bestD <= limit
}

// DidYouMean returns a hint "did you mean x?" or "".
func DidYouMean(name string, candidates []string) string {
	if c, ok := Closest(name, candidates); ok && c != name {
		return "did you mean " + c + "?"
	}
	return ""
}

// distance is the Levenshtein distance of a and b (bytes).
func distance(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// atItem makes errors point into the source of select item i, when the
// items came from separate fragments.
func (b *binder) atItem(i int) {
	if i < len(b.itemFiles) {
		b.file = b.itemFiles[i]
	}
}
