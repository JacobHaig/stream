package editor

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/uhstray-io/stream/internal/sql/ast"
)

// Mode says which shape of SQL to generate.
type Mode int

const (
	// Expanded gives every node its own table, named after the node. It is
	// what validation compiles: the planner then reports one schema and
	// one set of errors per node, keyed by the node's own nodeID, with no tree
	// walking and no guessing about which operator came from which step.
	Expanded Mode = iota
	// Compact gives one statement per sink, with the steps that feed it
	// folded in. It is what the editor saves, because it is what a person
	// reads.
	Compact
)

// A relation is one SELECT. Keeping it as a structure rather than a string
// is what lets a step fold into the step before it — a filter over a plain
// source is a WHERE, not another layer of brackets — and it is what keeps
// the text a person typed separate from the text the generator wrote.
type relation struct {
	distinct bool
	join     bool
	from     text
	items    text // nil means *
	where    text
	groupBy  text
	// raw is a whole query as a person wrote it. A relation with raw set
	// has no other part, and a step after it reads it as a subquery.
	raw text
	// name is the name SQL a person wrote uses for this relation when it
	// is a side of a join with no name of its own. Only the expanded
	// shape sets it, where each table has the name of its node.
	name string
}

// text is a run of SQL made of pieces.
type text []piece

// piece is either text the generator wrote, text the user typed (which
// carries the node and field it came from, so an error can be pointed at
// the exact characters), or a nested relation.
type piece struct {
	text  string
	node  string
	field string
	sub   *relation
}

func plain(parts ...string) text { return text{{text: strings.Join(parts, "")}} }

// typed is text the user typed, as they typed it.
func typed(node *Node, field string) text {
	return text{{text: node.Fields[field], node: node.NodeID, field: field}}
}

// quoted is a field written as a SQL string. The span covers what is
// inside the quotes, so an error on it underlines what the user typed.
func quoted(node *Node, field string) text {
	value := ast.QuoteString(node.Fields[field])
	return text{{text: "'"}, {text: value[1 : len(value)-1], node: node.NodeID, field: field}, {text: "'"}}
}

func nested(rel relation) text { return text{{sub: &rel}} }

func joinText(parts ...text) text {
	var out text
	for _, part := range parts {
		out = append(out, part...)
	}
	return out
}

// plainSource reports whether a relation is only a FROM, so that the next
// step can add its own clauses to it instead of nesting it.
func (rel relation) plainSource() bool {
	return rel.raw == nil && !rel.distinct && rel.items == nil && rel.where == nil && rel.groupBy == nil
}

// open returns a relation the next step can add clauses to: the relation
// itself when it has none that would be in the way, else a nested query.
func (rel relation) open(allowWhere bool) relation {
	if rel.raw == nil && !rel.distinct && rel.items == nil && rel.groupBy == nil && (allowWhere || rel.where == nil) {
		return rel
	}
	return relation{from: nested(rel)}
}

// File is one generated SQL file.
type File struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// Span is where one field's text ended up in a generated file.
type Span struct {
	File    string
	Node    string
	Field   string
	Line    int // 1-based
	Column  int // 1-based, where the field's text starts
	Length  int // rune count on this line
	offset  int // UTF-16 length of earlier lines in this field
	content string
}

// SQL is generated SQL together with the map back to what the user typed.
type SQL struct {
	Files []File
	// Tables maps a node nodeID to the table its statement creates.
	Tables map[string]string
	spans  []Span
}

// Text returns every file joined, for the single-file cases.
func (sql *SQL) Text() string {
	parts := make([]string, len(sql.Files))
	for index, file := range sql.Files {
		parts[index] = file.Text
	}
	return strings.Join(parts, "\n")
}

// Locate maps a position in a generated file back to the field the user
// typed and the offset inside it. ok is false when the position is in text
// the generator wrote itself; the caller then reports the problem against
// the whole node rather than underlining the wrong characters.
func (sql *SQL) Locate(file string, line, column int) (node, field string, offset int, found bool) {
	best := -1
	for index, span := range sql.spans {
		if span.File != file || span.Line != line {
			continue
		}
		if column < span.Column || column > span.Column+span.Length {
			continue
		}
		if best < 0 || span.Length < sql.spans[best].Length {
			best = index
		}
	}
	if best < 0 {
		return "", "", 0, false
	}
	span := sql.spans[best]
	return span.Node, span.Field, span.offset + units(string([]rune(span.content)[:column-span.Column])), true
}

// emitter writes one SQL file and remembers where each field's text went.
type emitter struct {
	file   string
	buf    strings.Builder
	line   int
	column int
	spans  *[]Span
}

func newEmitter(file string, spans *[]Span) *emitter {
	return &emitter{file: file, line: 1, column: 1, spans: spans}
}

func (emit *emitter) write(text string) {
	emit.buf.WriteString(text)
	if newline := strings.LastIndexByte(text, '\n'); newline >= 0 {
		emit.line += strings.Count(text, "\n")
		emit.column = 1 + utf8.RuneCountInString(text[newline+1:])
		return
	}
	emit.column += utf8.RuneCountInString(text)
}

// pieces writes a run of text, recording where each typed piece landed.
func (emit *emitter) pieces(parts text, indent string) {
	for _, part := range parts {
		if part.sub != nil {
			emit.write("(\n" + indent + "  ")
			emit.relation(*part.sub, indent+"  ")
			emit.write("\n" + indent + ")")
			continue
		}
		if part.field != "" {
			line, column, offset := emit.line, emit.column, 0
			for content := range strings.SplitSeq(part.text, "\n") {
				*emit.spans = append(*emit.spans, Span{File: emit.file, Node: part.node, Field: part.field, Line: line, Column: column, Length: utf8.RuneCountInString(content), offset: offset, content: content})
				line++
				column = 1
				offset += units(content) + 1
			}
		}
		emit.write(part.text)
	}
}

// relation writes one SELECT, one clause per line.
func (emit *emitter) relation(rel relation, indent string) {
	if rel.raw != nil {
		emit.pieces(rel.raw, indent)
		return
	}
	emit.write("SELECT ")
	if rel.distinct {
		emit.write("DISTINCT ")
	}
	if rel.items == nil {
		emit.write("*")
	} else {
		emit.pieces(rel.items, indent)
	}
	emit.write("\n" + indent + "FROM ")
	emit.pieces(rel.from, indent)
	if rel.where != nil {
		emit.write("\n" + indent + "WHERE ")
		emit.pieces(rel.where, indent)
	}
	if rel.groupBy != nil {
		emit.write("\n" + indent + "GROUP BY ")
		emit.pieces(rel.groupBy, indent)
	}
}

// declarations writes what an output declares between its name and AS:
// its expectations, its comment and its table options. The expanded shape
// leaves out the comment, which only the catalog shows, and a contract
// that names its inputs, because there each input is a step's table.
func (emit *emitter) declarations(node *Node, expanded bool) {
	if node.Field("expectations") != "" {
		emit.write(" (\n  ")
		emit.pieces(typed(node, "expectations"), "")
		emit.write("\n)")
	}
	if comment := node.Fields["comment"]; comment != "" && !expanded {
		emit.write("\nCOMMENT " + ast.QuoteString(comment))
	}
	if options := node.Field("options"); options != "" && !(expanded && namesInputs(options)) {
		emit.write("\n")
		emit.pieces(inlineExpression(node, "options"), "")
	}
}

var plainIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// DocumentError is a problem with the document itself, named at the node
// it belongs to.
type DocumentError struct {
	Node    string
	Field   string
	Message string
}

func (err *DocumentError) Error() string { return err.Message }

// Generate writes the document as SQL. only, when not nil, is the set of
// node ids to write: validation leaves out the nodes it already knows are
// unfinished, so that an empty field reads as "this field is required"
// rather than as a syntax error from the parser.
func (document *Document) Generate(mode Mode, only map[string]bool) (*SQL, error) {
	if err := document.checkGraph(); err != nil {
		return nil, err
	}
	issues := &Result{}
	document.check(issues)
	for _, problem := range issues.Problems {
		if only == nil || only[problem.Node] {
			return nil, &DocumentError{Node: problem.Node, Field: problem.Field, Message: problem.Message}
		}
	}
	order, err := document.Order()
	if err != nil {
		return nil, err
	}
	included := func(nodeID string) bool { return only == nil || only[nodeID] }
	wired := document.inputsOf()
	sql := &SQL{Tables: map[string]string{}}

	if mode == Expanded {
		retracts := document.retracting(order)
		// SQL a person wrote names this pipeline's tables by their own
		// names. Each output then also gets a table under its own name,
		// which reads the output's table.
		named := slices.ContainsFunc(document.Nodes, func(node *Node) bool {
			return included(node.NodeID) && (node.Kind == "sql" || node.Kind == "sql_statement" ||
				node.Kind == "read_table" && TableName(node.Field("location")))
		})
		folded := map[string]relation{}
		for _, nodeID := range order {
			node := document.Lookup(nodeID)
			kind, known := Kinds[node.Kind]
			if !known || !included(nodeID) {
				continue
			}
			if node.Kind == "sql_statement" {
				emit := newEmitter(nodeID+".sql", &sql.spans)
				emit.pieces(inlineExpression(node, "statement"), "")
				emit.write(";\n")
				sql.Files = append(sql.Files, File{Name: nodeID + ".sql", Text: emit.buf.String()})
				sql.Tables[nodeID] = statementTable(node.Fields["statement"])
				continue
			}
			inputs := make([]relation, len(wired[nodeID]))
			ready := true
			for index, upstream := range wired[nodeID] {
				if upstream == "" || !included(upstream) || sql.Tables[upstream] == "" {
					ready = false
					break
				}
				inputs[index] = relation{from: plain(ast.QuoteIdent(sql.Tables[upstream])), name: document.tableName(upstream)}
			}
			if !ready {
				continue
			}
			// A join with a side that has no name of its own is SQL a
			// person wrote, whose expressions name the tables it joins. The
			// steps below it, up to the output, read it the way the saved
			// SQL does: a join with no name for its left side continues it
			// as one flat chain, a JOIN b ON ... JOIN c ON ..., and any
			// other step adds its clauses to it.
			readsJoin := false
			if len(inputs) > 0 && kind.Group != GroupSink && (node.Kind != "join" || node.Field("left_alias") == "") {
				if left, known := folded[wired[nodeID][0]]; known {
					inputs[0], readsJoin = left, true
				}
			}
			tableKind := "STREAMING TABLE"
			if retracts[nodeID] {
				tableKind = "MATERIALIZED VIEW"
			}
			if kind.Group == GroupSink && kind.TableKind != "" {
				tableKind = kind.TableKind
			}
			emit := newEmitter(nodeID+".sql", &sql.spans)
			emit.write("CREATE " + tableKind + " " + ast.QuoteIdent(nodeID))
			if kind.Group == GroupSink {
				emit.declarations(node, true)
			}
			emit.write(" AS\n")
			built := kind.Build(node, inputs)
			if readsJoin || node.Kind == "join" && (node.Field("left_alias") == "" || node.Field("right_alias") == "") {
				folded[nodeID] = built
			}
			emit.relation(built, "")
			emit.write(";\n")
			if name := node.Field("name"); named && kind.Group == GroupSink && name != "" {
				emit.write("\nCREATE " + tableKind + " " + ast.QuoteIdent(name) + " AS SELECT * FROM " + ast.QuoteIdent(nodeID) + ";\n")
			}
			sql.Files = append(sql.Files, File{Name: nodeID + ".sql", Text: emit.buf.String()})
			sql.Tables[nodeID] = nodeID
		}
		return sql, nil
	}

	// A dangling branch has no SQL representation. A draft can still
	// validate it, but saving it would hide a step from the runtime.
	if only == nil && len(document.Sinks()) > 0 {
		downstream := document.consumers()
		for _, node := range document.Nodes {
			if Kinds[node.Kind].Group != GroupSink && len(downstream[node.NodeID]) == 0 {
				return nil, &DocumentError{Node: node.NodeID, Message: "connect this step to an output before saving"}
			}
		}
	}
	var sinks []string
	emit := newEmitter(document.Pipeline+".sql", &sql.spans)
	emit.write("-- " + document.Pipeline + "\n-- Written by the stream workspace editor.\n")
	for _, nodeID := range document.Sinks() {
		if !included(nodeID) {
			continue
		}
		node := document.Lookup(nodeID)
		kind := Kinds[node.Kind]
		if node.Kind == "sql_statement" {
			emit.write("\n")
			emit.pieces(inlineExpression(node, "statement"), "")
			emit.write(";\n")
			sql.Tables[nodeID] = statementTable(node.Fields["statement"])
			sinks = append(sinks, nodeID)
			continue
		}
		name := node.Field("name")
		if name == "" {
			continue
		}
		body, err := document.fold(nodeID, wired, included)
		if err != nil {
			return nil, err
		}
		emit.write("\nCREATE " + kind.TableKind + " " + ast.QuoteIdent(name))
		emit.declarations(node, false)
		emit.write(" AS\n")
		emit.relation(body, "")
		emit.write(";\n")
		sql.Tables[nodeID] = name
		sinks = append(sinks, nodeID)
	}
	output := emit.buf.String()
	fresh, err := FromSQL(document.Pipeline, output)
	if err != nil {
		return nil, err
	}
	if len(fresh.original.statements) != len(sinks) {
		return nil, fmt.Errorf("the generated SQL does not match the outputs")
	}
	if document.original != nil && len(sinks) == len(document.Sinks()) {
		output, err = document.original.render(document.Pipeline, sinks, fresh.original)
		if err != nil {
			return nil, err
		}
		sql.spans = nil
	}
	sql.Files = []File{{Name: document.Pipeline + ".sql", Text: output}}
	return sql, nil
}

// tableName is the name SQL a person wrote uses for the rows of a step:
// the name of an output, or the name a read_table step reads. Other steps
// have none.
func (document *Document) tableName(nodeID string) string {
	node := document.Lookup(nodeID)
	switch {
	case Kinds[node.Kind].Group == GroupSink:
		return node.Field("name")
	case node.Kind == "read_table" && TableName(node.Field("location")):
		return node.Field("location")
	}
	return ""
}

// fold returns the relation a node produces with the steps feeding it
// folded in, so that a chain of steps reads as one query.
func (document *Document) fold(nodeID string, wired map[string][]string, included func(string) bool) (relation, error) {
	node := document.Lookup(nodeID)
	kind, known := Kinds[node.Kind]
	if !known {
		return relation{}, &DocumentError{Node: nodeID, Message: "unknown step kind " + node.Kind}
	}
	inputs := make([]relation, len(wired[nodeID]))
	for index, upstream := range wired[nodeID] {
		if upstream == "" || !included(upstream) {
			return relation{}, &DocumentError{Node: nodeID, Message: "nothing is connected to this step"}
		}
		if source := document.Lookup(upstream); Kinds[source.Kind].Group == GroupSink {
			inputs[index] = relation{from: plain(ast.QuoteIdent(source.Field("name")))}
			continue
		}
		folded, err := document.fold(upstream, wired, included)
		if err != nil {
			return relation{}, err
		}
		inputs[index] = folded
	}
	return kind.Build(node, inputs), nil
}
