package editor

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// FromSQL reads a pipeline's SQL back into a document the canvas can draw.
//
// It reads the shapes the editor writes, which is the shape most hand
// written pipelines have: one CREATE per table, over a chain of nested
// queries. A statement it cannot take apart is an error that names the
// statement, rather than a drawing that quietly means something else.
func FromSQL(pipeline, text string) (*Document, error) {
	file, err := parser.ParseFile(pipeline+".sql", text)
	if err != nil {
		return nil, err
	}
	tokens, err := lexer.Tokenize(file.Name, text)
	if err != nil {
		return nil, err
	}
	original := &sourceFile{text: text}
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: pipeline, Nodes: []*Node{}, Edges: []Edge{}, original: original}
	reader := &sqlReader{document: document, tokens: tokens, tables: map[string]*Node{}}
	for _, statement := range file.Statements {
		create, ok := statement.(*ast.CreateTable)
		if !ok {
			return nil, fmt.Errorf("%s: %w", ast.String(statement), errUnsupportedShape)
		}
		if create.Private || len(create.Name) != 1 || len(create.Columns) > 0 ||
			len(create.Constraints) > 0 || len(create.Gates) > 0 || create.Contract != nil ||
			len(create.PartitionBy) > 0 || len(create.ClusterBy) > 0 || len(create.Properties) > 0 {
			return nil, fmt.Errorf("table %s has declarations the canvas cannot preserve: %w", create.Name.Last(), errUnsupportedShape)
		}
		if create.Query == nil {
			return nil, fmt.Errorf("table %s has no query: %w", create.Name.Last(), errUnsupportedShape)
		}
		kind := "streaming_table"
		if create.Kind == ast.MaterializedView {
			kind = "materialized_view"
		}
		comment := ""
		if create.Comment != nil {
			comment = create.Comment.Value
		}
		name := create.Name.Last()
		if name == "" || reader.tables[name] != nil {
			return nil, fmt.Errorf("empty or duplicate table name %q: %w", name, errUnsupportedShape)
		}
		reader.tables[name] = &Node{NodeID: stepKey{pipeline, name, kind, 0}.id(), Kind: kind, Fields: fieldsOf("name", name, "comment", comment)}
	}
	for _, statement := range file.Statements {
		create := statement.(*ast.CreateTable)
		reader.table = create.Name.Last()
		reader.count = map[string]int{}
		sink := reader.tables[reader.table]
		part := &sourceStatement{sink: sink.NodeID, start: create.Pos().Offset}
		reader.part = part
		original.statements = append(original.statements, part)
		for _, item := range reader.at(create.Pos()) {
			if item.Kind == token.EOF {
				break
			}
			part.end = item.End
			if item.IsPunct(";") {
				break
			}
		}
		upstream, err := reader.query(create.Query)
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", reader.table, err)
		}
		reader.record(sink)
		reader.single("name", create.Name.Pos())
		if create.Comment == nil {
			reader.insertAfter("comment", create.Name.Pos())
		} else {
			reader.optional("comment", create.Comment.Pos(), 1)
		}
		reader.connect(upstream, sink, "rows")
	}
	if _, err := document.Order(); err != nil {
		return nil, err
	}
	result := &Result{}
	document.check(result)
	if len(result.Problems) > 0 {
		return nil, fmt.Errorf("%s: %w", result.Problems[0].Message, errUnsupportedShape)
	}
	Autolayout(document)
	return document, nil
}

// Each output has an independent namespace. Moving a statement or editing
// an expression cannot renumber steps in the same or another output.
type stepKey struct {
	pipeline, table, kind string
	occurrence            int
}

func (key stepKey) id() string {
	digest := hashOf(strings.Join([]string{key.pipeline, key.table, key.kind, strconv.Itoa(key.occurrence)}, "\x00"))
	return "n_" + digest[len("sha256:"):len("sha256:")+24]
}

type sqlReader struct {
	document *Document
	tokens   []token.Token
	tables   map[string]*Node
	table    string
	count    map[string]int
	part     *sourceStatement
}

func (reader *sqlReader) record(node *Node) {
	reader.document.Nodes = append(reader.document.Nodes, node)
	reader.part.steps = append(reader.part.steps, sourceStep{kind: node.Kind, fields: maps.Clone(node.Fields), ranges: map[string][]byteRange{}})
}

func (reader *sqlReader) add(kind string, fields map[string]string) *Node {
	key := stepKey{reader.document.Pipeline, reader.table, kind, reader.count[kind]}
	reader.count[kind]++
	node := &Node{NodeID: key.id(), Kind: kind, Fields: fields}
	reader.record(node)
	return node
}

func (reader *sqlReader) connect(from, into *Node, port string) {
	if from == nil || into == nil {
		return
	}
	reader.document.Edges = append(reader.document.Edges,
		Edge{FromNode: from.NodeID, FromPort: "rows", ToNode: into.NodeID, ToPort: port})
}

// query returns the node that produces a query's rows.
func (reader *sqlReader) query(query *ast.Query) (*Node, error) {
	if query.HasOrderOrLimit() {
		return nil, fmt.Errorf("ORDER BY or LIMIT: %w", errUnsupportedShape)
	}
	if len(query.With) > 0 {
		return nil, fmt.Errorf("WITH: %w", errUnsupportedShape)
	}
	selection, ok := query.Body.(*ast.Select)
	if !ok {
		return nil, fmt.Errorf("%s: %w", ast.String(query), errUnsupportedShape)
	}
	return reader.selection(selection)
}

func (reader *sqlReader) selection(selection *ast.Select) (*Node, error) {
	if selection.Having != nil {
		return nil, fmt.Errorf("HAVING: %w", errUnsupportedShape)
	}
	current, err := reader.from(selection.From, "")
	if err != nil {
		return nil, err
	}
	if selection.Where != nil {
		filter := reader.add("filter", fieldsOf("condition", ast.String(selection.Where)))
		reader.clause(selection, "WHERE", "condition")
		reader.connect(current, filter, "rows")
		current = filter
	}
	if selection.GroupByAll {
		return nil, fmt.Errorf("GROUP BY ALL: %w", errUnsupportedShape)
	}
	if len(selection.GroupBy) > 0 {
		keys := make([]string, len(selection.GroupBy))
		for index, key := range selection.GroupBy {
			keys[index] = ast.String(key)
		}
		if len(selection.Items) <= len(keys) {
			return nil, fmt.Errorf("missing aggregate items: %w", errUnsupportedShape)
		}
		for index, key := range keys {
			if itemText(selection.Items[index]) != key {
				return nil, fmt.Errorf("GROUP BY keys must appear first in order: %w", errUnsupportedShape)
			}
		}
		var totals []string
		for _, item := range selection.Items[len(keys):] {
			totals = append(totals, itemText(item))
		}
		aggregate := reader.add("aggregate", fieldsOf(
			"keys", strings.Join(keys, ", "), "aggregates", strings.Join(totals, ", ")))
		reader.aggregateRanges(selection, len(keys))
		reader.connect(current, aggregate, "rows")
		current = aggregate
	} else {
		current = reader.project(current, selection)
	}
	if selection.Distinct {
		distinct := reader.add("distinct", fieldsOf())
		reader.connect(current, distinct, "rows")
		current = distinct
	}
	return current, nil
}

// project turns a select list into the step that makes it: nothing for a
// bare star, an added column for a star plus one named item, a column pick
// for a list of plain names, or a projection for other expressions.
func (reader *sqlReader) project(current *Node, selection *ast.Select) *Node {
	items := selection.Items
	if step := reader.columnStep(current, items); step != nil {
		return step
	}
	bareStar := func(item *ast.SelectItem) bool {
		star, ok := item.Expr.(*ast.Star)
		return ok && item.Alias == nil && len(star.Qualifier) == 0 && len(star.Except) == 0
	}
	switch {
	case len(items) == 1 && bareStar(items[0]):
		return current
	case len(items) == 2 && bareStar(items[0]) && items[1].Alias != nil:
		added := reader.add("with_column", fieldsOf(
			"name", items[1].Alias.Name, "expression", ast.String(items[1].Expr)))
		reader.addColumnRanges(selection, items[1].Alias.Pos())
		reader.connect(current, added, "rows")
		return added
	}
	kind, field := "select", "columns"
	values := make([]string, len(items))
	for index, item := range items {
		if _, column := item.Expr.(*ast.ColumnRef); !column || item.Alias != nil {
			kind, field = "project", "projections"
		}
		values[index] = itemText(item)
	}
	picked := reader.add(kind, fieldsOf(field, strings.Join(values, ", ")))
	reader.clause(selection, "SELECT", field)
	reader.connect(current, picked, "rows")
	return picked
}

func (reader *sqlReader) from(ref ast.TableRef, alias string) (*Node, error) {
	matches := func(name *ast.Ident) bool {
		return name == nil && alias == "" || name != nil && name.Name == alias && alias != ""
	}
	switch source := ref.(type) {
	case *ast.TableFunc:
		if !matches(source.Alias) {
			break
		}
		if source.Name != "read_files" {
			kind := Kinds[source.Name]
			if kind == nil || kind.Group != GroupSource || source.Name == "read_table" || len(source.Args) != len(kind.Fields) {
				break
			}
			// Each connector argument is a positional string in palette order.
			fields := map[string]string{}
			for index, arg := range source.Args {
				literal, ok := arg.(*ast.Literal)
				if !ok || literal.Kind != ast.LitString {
					return nil, fmt.Errorf("%s argument: %w", source.Name, errUnsupportedShape)
				}
				fields[kind.Fields[index].Name] = literal.Value
			}
			node := reader.add(source.Name, fields)
			for index, arg := range source.Args {
				reader.single(kind.Fields[index].Name, arg.Pos())
			}
			return node, nil
		}
		fields := map[string]string{"max_files": ""}
		positions := map[string]ast.Pos{}
		for index, arg := range source.Args {
			field := "folder"
			if index > 0 {
				named, ok := arg.(*ast.NamedArg)
				if !ok {
					return nil, fmt.Errorf("extra read_files argument: %w", errUnsupportedShape)
				}
				switch strings.ToLower(named.Name.Name) {
				case "format":
					field = "format"
				case "maxfilesperepoch":
					field = "max_files"
				default:
					return nil, fmt.Errorf("read_files option %s: %w", named.Name.Name, errUnsupportedShape)
				}
				arg = named.Value
			}
			value, ok := arg.(*ast.Literal)
			if !ok || value.Value == "" || positions[field].IsValid() ||
				(value.Kind != ast.LitString && !(field == "max_files" && value.Kind == ast.LitInt)) {
				return nil, fmt.Errorf("invalid or repeated read_files %s: %w", field, errUnsupportedShape)
			}
			fields[field] = value.Value
			positions[field] = value.Pos()
		}
		fields["format"] = strings.ToLower(fields["format"])
		node := reader.add("read_files", fields)
		for field, pos := range positions {
			if field == "max_files" {
				reader.optional(field, pos, 3)
			} else {
				reader.single(field, pos)
			}
		}
		if !positions["max_files"].IsValid() && positions["format"].IsValid() {
			reader.insertAfter("max_files", positions["format"])
		}
		return node, nil
	case *ast.Subquery:
		if matches(source.Alias) {
			return reader.query(source.Query)
		}
	case *ast.TableName:
		if len(source.Name) == 1 && matches(source.Alias) {
			name := source.Name.Last()
			if sink := reader.tables[name]; sink != nil {
				reader.part.steps = append(reader.part.steps, sourceStep{kind: "reference", fields: fieldsOf("name", name), ranges: map[string][]byteRange{}})
				reader.single("name", source.Name.Pos())
				return sink, nil
			}
			// check validates the location before accepting this document.
			node := reader.add("read_table", fieldsOf("location", name))
			reader.single("location", source.Name.Pos())
			return node, nil
		}
	case *ast.Join:
		if alias != "" || source.On == nil || source.Type > ast.FullJoin {
			break
		}
		left, err := reader.from(source.Left, "left_rows")
		if err != nil {
			return nil, err
		}
		right, err := reader.from(source.Right, "right_rows")
		if err != nil {
			return nil, err
		}
		kind := strings.ToLower(strings.TrimSuffix(source.Type.String(), " JOIN"))
		join := reader.add("join", fieldsOf("kind", kind, "on", ast.String(source.On)))
		reader.connect(left, join, "left")
		reader.connect(right, join, "right")
		reader.joinRanges(source)
		return join, nil
	}
	return nil, fmt.Errorf("unsupported FROM or alias: %w", errUnsupportedShape)
}

func itemText(item *ast.SelectItem) string {
	text := ast.String(item.Expr)
	if item.Alias != nil {
		text += " AS " + ast.QuoteIdent(item.Alias.Name)
	}
	return text
}
