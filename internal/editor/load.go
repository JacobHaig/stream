package editor

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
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
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: pipeline}
	reader := &sqlReader{document: document, text: text}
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
		upstream, err := reader.query(create.Query)
		if err != nil {
			return nil, err
		}
		kind := "streaming_table"
		if create.Kind == ast.MaterializedView {
			kind = "materialized_view"
		}
		comment := ""
		if create.Comment != nil {
			comment = literalText(create.Comment)
		}
		sink := reader.add(kind, fieldsOf("name", create.Name.Last(), "comment", comment))
		reader.connect(upstream, sink, "rows")
	}
	Autolayout(document)
	return document, nil
}

// sqlReader turns one statement into a chain of nodes.
type sqlReader struct {
	document *Document
	text     string
	counter  int
}

func (reader *sqlReader) add(kind string, fields map[string]string) *Node {
	reader.counter++
	node := &Node{NodeID: NewNodeID(), Kind: kind, Fields: fields}
	reader.document.Nodes = append(reader.document.Nodes, node)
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
	if selection.Distinct || selection.Having != nil {
		return nil, fmt.Errorf("DISTINCT or HAVING: %w", errUnsupportedShape)
	}
	current, err := reader.from(selection.From)
	if err != nil {
		return nil, err
	}
	if selection.Where != nil {
		filter := reader.add("filter", fieldsOf("condition", ast.String(selection.Where)))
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
		var totals []string
		for _, item := range selection.Items {
			text := itemText(item)
			if containsFold(keys, text) {
				continue
			}
			totals = append(totals, text)
		}
		aggregate := reader.add("aggregate", fieldsOf(
			"keys", strings.Join(keys, ", "), "aggregates", strings.Join(totals, ", ")))
		reader.connect(current, aggregate, "rows")
		return aggregate, nil
	}
	return reader.project(current, selection)
}

// project turns a select list into the step that makes it: nothing for a
// bare star, an added column for a star plus one named item, a column pick
// for a list of plain names.
func (reader *sqlReader) project(current *Node, selection *ast.Select) (*Node, error) {
	items := selection.Items
	bareStar := func(item *ast.SelectItem) bool {
		star, ok := item.Expr.(*ast.Star)
		return ok && item.Alias == nil && len(star.Qualifier) == 0 && len(star.Except) == 0
	}
	switch {
	case len(items) == 1 && bareStar(items[0]):
		return current, nil
	case len(items) == 2 && bareStar(items[0]) && items[1].Alias != nil:
		added := reader.add("with_column", fieldsOf(
			"name", items[1].Alias.Name, "expression", ast.String(items[1].Expr)))
		reader.connect(current, added, "rows")
		return added, nil
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item.Alias != nil {
			return nil, fmt.Errorf("the select list of %s: %w", ast.String(selection), errUnsupportedShape)
		}
		if _, isColumn := item.Expr.(*ast.ColumnRef); !isColumn {
			return nil, fmt.Errorf("the select list of %s: %w", ast.String(selection), errUnsupportedShape)
		}
		names = append(names, ast.String(item.Expr))
	}
	picked := reader.add("select", fieldsOf("columns", strings.Join(names, ", ")))
	reader.connect(current, picked, "rows")
	return picked, nil
}

func (reader *sqlReader) from(ref ast.TableRef) (*Node, error) {
	switch source := ref.(type) {
	case nil:
		return nil, fmt.Errorf("a query with no FROM: %w", errUnsupportedShape)
	case *ast.TableFunc:
		if source.Name != "read_files" {
			return nil, fmt.Errorf("%s(): %w", source.Name, errUnsupportedShape)
		}
		fields := map[string]string{"format": "json"}
		for index, argument := range source.Args {
			switch typed := argument.(type) {
			case *ast.NamedArg:
				switch strings.ToLower(typed.Name.Name) {
				case "format":
					fields["format"] = strings.ToLower(literalText(typed.Value))
				case "maxfilesperepoch":
					fields["max_files"] = literalText(typed.Value)
				default:
					return nil, fmt.Errorf("read_files option %s: %w", typed.Name.Name, errUnsupportedShape)
				}
			default:
				if index != 0 {
					return nil, fmt.Errorf("extra read_files argument: %w", errUnsupportedShape)
				}
				fields["folder"] = literalText(argument)
			}
		}
		return reader.add("read_files", fields), nil
	case *ast.Subquery:
		return reader.query(source.Query)
	case *ast.TableName:
		return nil, fmt.Errorf("reading table %s: %w", source.Name.Last(), errUnsupportedShape)
	case *ast.Join:
		return nil, fmt.Errorf("a join: %w", errUnsupportedShape)
	}
	return nil, fmt.Errorf("%T: %w", ref, errUnsupportedShape)
}

func itemText(item *ast.SelectItem) string {
	text := ast.String(item.Expr)
	if item.Alias != nil {
		text += " AS " + ast.QuoteIdent(item.Alias.Name)
	}
	return text
}

func literalText(expr ast.Expr) string {
	literal, ok := expr.(*ast.Literal)
	if !ok {
		return ast.String(expr)
	}
	if literal.Kind == ast.LitString {
		return literal.Value
	}
	return strings.Trim(ast.String(literal), "'")
}

func containsFold(list []string, want string) bool {
	for _, item := range list {
		if strings.EqualFold(item, want) {
			return true
		}
	}
	return false
}
