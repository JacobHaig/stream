package editor

import (
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// The column steps below are each one SELECT the planner already supports,
// so they compile to the same projection a hand-written query does. A step
// that changes a column in place writes it as
//
//	SELECT * EXCEPT (c), f(c) AS c
//
// because the SQL has no way to replace a column where it stands without
// naming every other column, and the editor does not know the columns
// when it writes the SQL. The changed column therefore moves to the end.
// FromSQL recognises exactly these shapes, so a saved step reopens as the
// step it was.

// castTypes are the types a column can be changed to: the ones the planner
// stores, in lower case, as the choice shows them.
var castTypes = []string{"bigint", "double", "string", "boolean", "date", "timestamp"}

// textCleanups maps each cleanup to the functions it applies, innermost
// first.
var textCleanups = map[string][]string{
	"trim":       {"trim"},
	"lower":      {"lower"},
	"upper":      {"upper"},
	"trim_lower": {"trim", "lower"},
	"trim_upper": {"trim", "upper"},
}

var textCleanupOrder = []string{"trim", "lower", "upper", "trim_lower", "trim_upper"}

// dateParts maps each part to the one-argument function that gives it.
var dateParts = map[string]string{
	"date": "to_date", "year": "year", "month": "month", "day": "day",
	"hour": "hour", "minute": "minute", "second": "second",
}

var datePartOrder = []string{"date", "year", "month", "day", "hour", "minute", "second"}

const movesToEnd = " The changed column moves to the end of the row."

func columnField(label, help string) Field {
	return Field{Name: "column", Label: label, Type: FieldColumn, Required: true, Placeholder: "amount", Help: help}
}

// replaceColumn keeps every column but one and adds value under that
// column's name.
func replaceColumn(node *Node, inputs []relation, value text) relation {
	out := inputs[0].open(true)
	out.items = joinText(plain("* EXCEPT ("), identField(node, "column"), plain("), "),
		value, plain(" AS "), identField(node, "column"))
	return out
}

// inlineExpression is a typed SQL field written in the middle of a
// line. A trailing line comment would swallow the rest of the line, so the
// line ends after it.
func inlineExpression(node *Node, field string) text {
	value := typed(node, field)
	tokens, err := lexer.Tokenize(field, node.Fields[field])
	if err != nil || len(tokens) < 2 {
		return value
	}
	if end := tokens[len(tokens)-2].End; strings.Contains(node.Fields[field][end:], "--") {
		return joinText(value, plain("\n"))
	}
	return value
}

func init() {
	register(&Kind{
		Name: "rename_column", Label: "Rename a column", Group: GroupTransform,
		Help:   "Give one column a new name." + movesToEnd,
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			columnField("Column", "The column to rename."),
			{Name: "name", Label: "New name", Type: FieldText, Required: true, Placeholder: "total"},
		},
		Summary: "{column} to {name}",
		names:   "name",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = joinText(plain("* EXCEPT ("), identField(node, "column"), plain("), "),
				identField(node, "column"), plain(" AS "), identField(node, "name"))
			return out
		},
	})

	register(&Kind{
		Name: "drop_columns", Label: "Drop columns", Group: GroupTransform,
		Help:   "Keep every column except the ones you name.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "columns", Label: "Columns to drop", Type: FieldColumns, Required: true, Placeholder: "internal_id, notes"},
		},
		Summary: "without {columns}",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = joinText(plain("* EXCEPT ("), inlineExpression(node, "columns"), plain(")"))
			return out
		},
	})

	register(&Kind{
		Name: "cast_column", Label: "Change type", Group: GroupTransform,
		Help: "Convert one column to another type. A value that cannot be converted stops the run." +
			movesToEnd,
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			columnField("Column", "The column to convert."),
			{Name: "type", Label: "New type", Type: FieldChoice, Required: true, Choices: castTypes, Default: "string"},
		},
		Summary: "{column} as {type}",
		Build: func(node *Node, inputs []relation) relation {
			kind := strings.ToUpper(orPlaceholder(node.Field("type"), "string"))
			return replaceColumn(node, inputs, joinText(plain("CAST("), identField(node, "column"), plain(" AS "+kind+")")))
		},
	})

	register(&Kind{
		Name: "fill_missing", Label: "Fill missing values", Group: GroupTransform,
		Help:   "Replace NULL in one column with a value." + movesToEnd,
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			columnField("Column", "The column with missing values."),
			{Name: "value", Label: "Fill with", Type: FieldExpression, Required: true, Placeholder: "0",
				Help: "A value of the column's type, such as 0 or 'unknown'."},
		},
		Summary: "{column} or {value}",
		Build: func(node *Node, inputs []relation) relation {
			return replaceColumn(node, inputs, joinText(plain("coalesce("), identField(node, "column"), plain(", "),
				inlineExpression(node, "value"), plain(")")))
		},
	})

	register(&Kind{
		Name: "clean_text", Label: "Clean text", Group: GroupTransform,
		Help:   "Trim spaces from a text column, change its case, or both." + movesToEnd,
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			columnField("Column", "A text column."),
			{Name: "operation", Label: "Change", Type: FieldChoice, Required: true, Choices: textCleanupOrder, Default: "trim",
				Help: "trim removes spaces at both ends; lower and upper change the case."},
		},
		Summary: "{operation} {column}",
		Build: func(node *Node, inputs []relation) relation {
			value := identField(node, "column")
			for _, function := range textCleanups[node.Field("operation")] {
				value = joinText(plain(function+"("), value, plain(")"))
			}
			return replaceColumn(node, inputs, value)
		},
	})

	register(&Kind{
		Name: "date_part", Label: "Date part", Group: GroupTransform,
		Help:   "Add a column with the date, year, month, day or time part of a date or timestamp column.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			columnField("From column", "A date or timestamp column."),
			{Name: "part", Label: "Part", Type: FieldChoice, Required: true, Choices: datePartOrder, Default: "date"},
			{Name: "name", Label: "New column", Type: FieldText, Required: true, Placeholder: "order_date"},
		},
		Summary: "{name} = {part} of {column}",
		names:   "name",
		Build: func(node *Node, inputs []relation) relation {
			function := orPlaceholder(dateParts[node.Field("part")], "to_date")
			out := inputs[0].open(true)
			out.items = joinText(plain("*, "+function+"("), identField(node, "column"), plain(") AS "),
				identField(node, "name"))
			return out
		},
	})
}

// plainColumn reports whether an expression is exactly the one unqualified
// column, and returns that column's name.
func plainColumn(expr ast.Expr) (string, bool) {
	column, ok := expr.(*ast.ColumnRef)
	if !ok || len(column.Parts) != 1 {
		return "", false
	}
	return column.Parts[0].Name, true
}

// starExcept returns the columns of "* EXCEPT (...)" when every one is
// unqualified.
func starExcept(item *ast.SelectItem) []*ast.ColumnRef {
	star, ok := item.Expr.(*ast.Star)
	if !ok || item.Alias != nil || len(star.Qualifier) > 0 {
		return nil
	}
	for _, column := range star.Except {
		if len(column.Parts) != 1 {
			return nil
		}
	}
	return star.Except
}

// argumentTokens returns the tokens of one function argument: from its
// first token to the comma or bracket that ends it at its own depth.
func argumentTokens(tokens []token.Token) []token.Token {
	depth := 0
	for index, item := range tokens {
		switch {
		case item.Kind == token.EOF:
			return nil
		case item.IsPunct("("), item.IsPunct("["):
			depth++
		case depth == 0 && (item.IsPunct(")") || item.IsPunct(",")):
			return tokens[:index]
		case item.IsPunct(")"), item.IsPunct("]"):
			depth--
		}
	}
	return nil
}

// columnStep reads back the column steps above, or returns nil for any
// other select list. It records each field's tokens, so an edit to one
// field changes only those tokens in the saved file.
func (reader *sqlReader) columnStep(current *Node, items []*ast.SelectItem) *Node {
	var except []*ast.ColumnRef
	if len(items) > 0 {
		except = starExcept(items[0])
	}
	if len(items) == 1 && len(except) > 0 {
		names := make([]string, len(except))
		for index, column := range except {
			names[index] = ast.String(column)
		}
		node := reader.add("drop_columns", fieldsOf("columns", strings.Join(names, ", ")))
		first := reader.at(except[0].Pos())
		reader.mark("columns", first[:len(first)-len(reader.at(except[len(except)-1].Pos()))+1])
		reader.connect(current, node, "rows")
		return node
	}
	if len(items) != 2 || items[1].Alias == nil {
		return nil
	}
	alias := items[1].Alias
	if star, ok := items[0].Expr.(*ast.Star); ok && items[0].Alias == nil && len(star.Qualifier) == 0 && len(star.Except) == 0 {
		return reader.datePart(current, items[1].Expr, alias)
	}
	if len(except) != 1 {
		return nil
	}
	column := except[0].Parts[0].Name
	// The column the value is computed from, and the step it makes.
	var source ast.Expr
	var kind string
	fields := fieldsOf("column", column)
	extra := func(*Node) {}
	switch expr := items[1].Expr.(type) {
	case *ast.ColumnRef:
		if alias.Name == column {
			return nil
		}
		source, kind = expr, "rename_column"
		fields["name"] = alias.Name
		extra = func(*Node) { reader.single("name", alias.Pos()) }
	case *ast.Cast:
		name := strings.ToLower(expr.Type.Name)
		if expr.Try || len(expr.Type.Params) > 0 || len(expr.Type.Elem) > 0 || len(expr.Type.Fields) > 0 || !slices.Contains(castTypes, name) {
			return nil
		}
		source, kind = expr.X, "cast_column"
		fields["type"] = name
		extra = func(*Node) { reader.single("type", expr.Type.Pos()) }
	case *ast.FuncCall:
		if expr.Star || expr.Distinct {
			return nil
		}
		if expr.Name == "coalesce" && len(expr.Args) == 2 {
			source, kind = expr.Args[0], "fill_missing"
			fields["value"] = ast.String(expr.Args[1])
			extra = func(*Node) { reader.mark("value", argumentTokens(reader.at(expr.Args[1].Pos()))) }
			break
		}
		operation, inner := cleanup(expr)
		if operation == "" {
			return nil
		}
		source, kind = inner, "clean_text"
		fields["operation"] = operation
	default:
		return nil
	}
	if name, isColumn := plainColumn(source); !isColumn || name != column || kind != "rename_column" && alias.Name != column {
		return nil
	}
	node := reader.add(kind, fields)
	reader.single("column", except[0].Pos())
	reader.single("column", source.Pos())
	if kind != "rename_column" {
		reader.single("column", alias.Pos())
	}
	extra(node)
	reader.connect(current, node, "rows")
	return node
}

// cleanup returns the text cleanup a chain of calls makes and the
// expression it is applied to, or "" when the chain is not one of them.
func cleanup(expr *ast.FuncCall) (string, ast.Expr) {
	var applied []string
	var inner ast.Expr = expr
	for {
		call, ok := inner.(*ast.FuncCall)
		if !ok || call.Star || call.Distinct || len(call.Args) != 1 || len(applied) == 2 {
			break
		}
		applied = append([]string{call.Name}, applied...)
		inner = call.Args[0]
	}
	for _, name := range textCleanupOrder {
		if slices.Equal(textCleanups[name], applied) {
			return name, inner
		}
	}
	return "", nil
}

// datePart reads back "*, year(c) AS name", or returns nil.
func (reader *sqlReader) datePart(current *Node, expr ast.Expr, alias *ast.Ident) *Node {
	call, ok := expr.(*ast.FuncCall)
	if !ok || call.Star || call.Distinct || len(call.Args) != 1 {
		return nil
	}
	column, isColumn := plainColumn(call.Args[0])
	if !isColumn {
		return nil
	}
	part := ""
	for _, name := range datePartOrder {
		if dateParts[name] == call.Name {
			part = name
		}
	}
	if part == "" {
		return nil
	}
	node := reader.add("date_part", fieldsOf("column", column, "part", part, "name", alias.Name))
	reader.single("part", call.Pos())
	reader.single("column", call.Args[0].Pos())
	reader.single("name", alias.Pos())
	reader.connect(current, node, "rows")
	return node
}
