package editor

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// FromSQL reads a pipeline's SQL back into a document the canvas can draw.
//
// Each CREATE of a table with a query becomes an output step fed by the
// steps of its query. A query, or a part of one, that the canvas cannot
// draw becomes a SQL query step that holds it as written, and a statement
// it cannot draw becomes a SQL statement step. A file is refused only when
// the document could not give the same SQL back: when it does not parse,
// or two outputs have one name.
func FromSQL(pipeline, text string) (*Document, error) {
	file := pipeline + ".sql"
	masked, holes, err := maskReferences(file, text)
	if err != nil {
		return nil, err
	}
	tokens, err := lexer.Tokenize(file, masked)
	if err != nil {
		return nil, err
	}
	statements, err := splitStatements(file, masked, tokens, holes)
	if err != nil {
		return nil, err
	}
	original := &sourceFile{text: text}
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: pipeline, Nodes: []*Node{}, Edges: []Edge{}, original: original}
	reader := &sqlReader{document: document, tokens: tokens, text: text, tables: map[string]*Node{}, keys: map[string]int{}}
	for _, statement := range statements {
		create, ok := statement.parsed.(*ast.CreateTable)
		if !ok {
			continue
		}
		shape := reader.output(create)
		if shape == nil {
			continue
		}
		name := create.Name.Last()
		if name == "" || reader.tables[name] != nil {
			return nil, fmt.Errorf("empty or duplicate table name %q: %w", name, errUnsupportedShape)
		}
		reader.tables[name] = shape.sink
		statement.output = shape
	}
	for _, statement := range statements {
		if statement.output == nil {
			reader.statement(statement)
			continue
		}
		shape := statement.output
		reader.table = shape.create.Name.Last()
		reader.count = map[string]int{}
		reader.part = &sourceStatement{sink: shape.sink.NodeID, start: statement.start, end: statement.end}
		original.statements = append(original.statements, reader.part)
		upstream := reader.drawnQuery(shape.create.Query, byteRange{shape.query, statement.last})
		reader.record(shape.sink)
		reader.single("name", shape.create.Name.Pos())
		reader.declared(shape)
		reader.connect(upstream, shape.sink, "rows")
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

// output returns how a CREATE of a table is drawn as an output step, or
// nil when the canvas keeps the whole statement as text.
func (reader *sqlReader) output(create *ast.CreateTable) *outputShape {
	if create.Private || len(create.Name) != 1 || create.Query == nil {
		return nil
	}
	shape := reader.declarations(create)
	if shape == nil {
		return nil
	}
	kind := "streaming_table"
	if create.Kind == ast.MaterializedView {
		kind = "materialized_view"
	}
	fields := fieldsOf("name", create.Name.Last(), "comment", "", "expectations", "", "options", "")
	if create.Comment != nil {
		fields["comment"] = create.Comment.Value
	}
	if shape.elements.end > 0 {
		fields["expectations"] = reader.text[shape.elements.start:shape.elements.end]
	}
	if shape.options.end > 0 {
		fields["options"] = reader.text[shape.options.start:shape.options.end]
	}
	shape.sink = &Node{NodeID: stepKey{reader.document.Pipeline, create.Name.Last(), kind, 0}.id(), Kind: kind, Fields: fields}
	if !fieldsValid(shape.sink) {
		return nil
	}
	return shape
}

// drawnQuery returns the step that produces a query's rows: the steps the
// canvas draws for it, or one SQL query step when it cannot draw them.
func (reader *sqlReader) drawnQuery(query *ast.Query, written byteRange) *Node {
	saved := reader.checkpoint()
	upstream, err := reader.query(query)
	if err == nil && reader.drawable(saved) {
		return upstream
	}
	reader.rollback(saved)
	return reader.sqlStep(written)
}

// sqlStep is a query the canvas keeps as written.
func (reader *sqlReader) sqlStep(written byteRange) *Node {
	node := reader.add("sql", fieldsOf("query", reader.text[written.start:written.end]))
	reader.markRange("query", written)
	return node
}

// statement adds a step that holds a whole statement as written.
func (reader *sqlReader) statement(statement *statementText) {
	text := reader.text[statement.start:statement.last]
	key := "statement:" + statementName(text)
	occurrence := reader.keys[key]
	reader.keys[key]++
	node := &Node{NodeID: stepKey{reader.document.Pipeline, key, "sql_statement", occurrence}.id(),
		Kind: "sql_statement", Fields: fieldsOf("statement", text)}
	reader.part = &sourceStatement{sink: node.NodeID, start: statement.start, end: statement.end}
	reader.document.original.statements = append(reader.document.original.statements, reader.part)
	reader.record(node)
	reader.markRange("statement", byteRange{statement.start, statement.last})
}

// readerState is where the reader was, so that it can go back there when
// a query turns out to be one it cannot draw.
type readerState struct {
	nodes, edges, steps int
	count               map[string]int
}

func (reader *sqlReader) checkpoint() readerState {
	return readerState{len(reader.document.Nodes), len(reader.document.Edges), len(reader.part.steps), maps.Clone(reader.count)}
}

func (reader *sqlReader) rollback(state readerState) {
	reader.document.Nodes = reader.document.Nodes[:state.nodes]
	reader.document.Edges = reader.document.Edges[:state.edges]
	reader.part.steps = reader.part.steps[:state.steps]
	reader.count = state.count
}

// drawable reports whether every step added since a checkpoint has the
// fields its form needs, so that a person sees a step they can change
// rather than a pipeline the editor refuses.
func (reader *sqlReader) drawable(state readerState) bool {
	for _, node := range reader.document.Nodes[state.nodes:] {
		if !fieldsValid(node) || len(duplicateNames(node)) > 0 {
			return false
		}
	}
	return true
}

// fieldsValid reports whether every field of a step is filled in where
// it must be and reads as its type.
func fieldsValid(node *Node) bool {
	for _, field := range Kinds[node.Kind].Fields {
		value := node.Fields[field.Name]
		if field.Required && strings.TrimSpace(value) == "" || value != "" && field.validate(value) != nil {
			return false
		}
	}
	return true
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
	tokens   []token.Token // of the text with each {{name}} masked
	text     string        // as written, with each {{name}}
	tables   map[string]*Node
	table    string
	count    map[string]int
	keys     map[string]int // statements kept as text, by what they define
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
	if selection.Qualify != nil {
		return nil, fmt.Errorf("QUALIFY: %w", errUnsupportedShape)
	}
	if reason := undrawnExpression(selection); reason != "" {
		return nil, fmt.Errorf("%s: %w", reason, errUnsupportedShape)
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

// Connector calls start with positional strings. Kafka also accepts
// named literals in any order. Keep a range for each so changing one
// option preserves the spelling and comments of the others.
func (reader *sqlReader) connector(source *ast.TableFunc, kind *Kind) (*Node, error) {
	fields := map[string]string{}
	positions := map[string]ast.Pos{}
	options := map[string]Field{}
	var last ast.Pos
	positional := 0
	for _, field := range kind.Fields {
		if field.kafkaOption != "" {
			options[strings.ToLower(field.kafkaOption)] = field
			fields[field.Name] = ""
			continue
		}
		if positional >= len(source.Args) {
			return nil, errUnsupportedShape
		}
		literal, ok := source.Args[positional].(*ast.Literal)
		if !ok || literal.Kind != ast.LitString {
			return nil, errUnsupportedShape
		}
		last = literal.Pos()
		fields[field.Name], positions[field.Name] = literal.Value, last
		positional++
	}
	for _, arg := range source.Args[positional:] {
		named, ok := arg.(*ast.NamedArg)
		if !ok {
			return nil, errUnsupportedShape
		}
		field, ok := options[strings.ToLower(named.Name.Name)]
		if !ok || positions[field.Name].IsValid() {
			return nil, errUnsupportedShape
		}
		literal, ok := named.Value.(*ast.Literal)
		if !ok || (literal.Kind != ast.LitString && literal.Kind != ast.LitInt && literal.Kind != ast.LitBool) {
			return nil, errUnsupportedShape
		}
		value := strings.TrimSpace(literal.Value)
		if value == "" {
			return nil, errUnsupportedShape
		}
		if field.Type == FieldChoice {
			value = strings.ToLower(value)
		}
		last = literal.Pos()
		fields[field.Name], positions[field.Name] = value, last
	}
	node := reader.add(source.Name, fields)
	for _, field := range kind.Fields {
		pos := positions[field.Name]
		if field.kafkaOption == "" {
			reader.single(field.Name, pos)
		} else if pos.IsValid() {
			reader.optional(field.Name, pos, 3)
		} else {
			reader.insertAfter(field.Name, last)
		}
	}
	return node, nil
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
			if kind == nil || kind.Group != GroupSource || source.Name == "read_table" {
				break
			}
			return reader.connector(source, kind)
		}
		fields := map[string]string{"max_files": "", "options": ""}
		positions := map[string]ast.Pos{}
		// Options without a field of their own are kept as written.
		var others []string
		var otherTokens [][]token.Token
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
					written := argumentTokens(reader.at(named.Pos()))
					if len(written) == 0 {
						return nil, fmt.Errorf("read_files option %s: %w", named.Name.Name, errUnsupportedShape)
					}
					others = append(others, reader.text[written[0].Pos.Offset:written[len(written)-1].End])
					otherTokens = append(otherTokens, written)
					continue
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
		fields["options"] = strings.Join(others, ", ")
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
		reader.readOptionRanges(source, otherTokens)
		return node, nil
	case *ast.Subquery:
		if !matches(source.Alias) {
			break
		}
		if numbersRows(source.Query) {
			// row_number() binds only with the filter of the query around
			// it, so the two stay in one SQL query step.
			return nil, fmt.Errorf("a window function in a subquery: %w", errUnsupportedShape)
		}
		saved := reader.checkpoint()
		node, err := reader.query(source.Query)
		if err == nil && reader.drawable(saved) {
			return node, nil
		}
		reader.rollback(saved)
		inside, closed := reader.bracketed(source.Lparen)
		if !closed {
			return nil, fmt.Errorf("subquery: %w", errUnsupportedShape)
		}
		return reader.sqlStep(inside), nil
	case *ast.TableName:
		// A read at an older version (AT ...) has no step of its own, so
		// it stays SQL rather than lose the clause.
		if len(source.Name) == 1 && source.Travel == nil && matches(source.Alias) {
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
		if alias != "" {
			break
		}
		kind := joinKindNames[source.Type]
		leftAlias, rightAlias := aliasOf(source.Left), aliasOf(source.Right)
		left, err := reader.from(source.Left, nameOf(leftAlias))
		if err != nil {
			return nil, err
		}
		right, err := reader.from(source.Right, nameOf(rightAlias))
		if err != nil {
			return nil, err
		}
		fields := fieldsOf("kind", kind, "on", "", "using", "", "left_alias", nameOf(leftAlias), "right_alias", nameOf(rightAlias))
		if source.On != nil {
			fields["on"] = ast.String(source.On)
		}
		var using []string
		for _, column := range source.Using {
			using = append(using, ast.QuoteIdent(column.Name))
		}
		fields["using"] = strings.Join(using, ", ")
		join := reader.add("join", fields)
		reader.connect(left, join, "left")
		reader.connect(right, join, "right")
		reader.joinRanges(source, leftAlias, rightAlias)
		return join, nil
	}
	return nil, fmt.Errorf("unsupported FROM or alias: %w", errUnsupportedShape)
}

// joinKindNames are the join types by their syntax, as the choice of the
// join step names them.
var joinKindNames = map[ast.JoinType]string{
	ast.InnerJoin: "inner", ast.LeftJoin: "left", ast.RightJoin: "right", ast.FullJoin: "full",
	ast.LeftSemiJoin: "semi", ast.LeftAntiJoin: "anti", ast.CrossJoin: "cross",
}

// aliasOf returns the alias a source in FROM is given, or nil.
func aliasOf(ref ast.TableRef) *ast.Ident {
	switch source := ref.(type) {
	case *ast.TableName:
		return source.Alias
	case *ast.TableFunc:
		return source.Alias
	case *ast.Subquery:
		return source.Alias
	}
	return nil
}

func nameOf(ident *ast.Ident) string {
	if ident == nil {
		return ""
	}
	return ident.Name
}

func itemText(item *ast.SelectItem) string {
	text := ast.String(item.Expr)
	if item.Alias != nil {
		text += " AS " + ast.QuoteIdent(item.Alias.Name)
	}
	return text
}

// A subquery reads a table the canvas cannot draw an edge from.
// A window function needs its ordering and any filter in the same step.
func queryStepExpression(expression ast.Expr) (ast.Expr, string) {
	var found ast.Expr
	var reason string
	ast.Inspect(expression, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.Subquery:
			found, reason = typed, "a scalar subquery"
		case *ast.InSubquery:
			found, reason = typed, "IN (subquery)"
		case *ast.Exists:
			found, reason = typed, "EXISTS"
		case *ast.FuncCall:
			if typed.Over != nil {
				found, reason = typed, "a window function"
			}
		}
		return found == nil
	})
	return found, reason
}

func undrawnExpression(selection *ast.Select) string {
	for _, item := range selection.Items {
		if _, reason := queryStepExpression(item.Expr); reason != "" {
			return reason
		}
	}
	_, reason := queryStepExpression(selection.Where)
	return reason
}

// numbersRows reports whether a subquery's select list has a window
// function.
func numbersRows(query *ast.Query) bool {
	selection, isSelect := query.Body.(*ast.Select)
	return isSelect && undrawnExpression(&ast.Select{Items: selection.Items}) != ""
}
