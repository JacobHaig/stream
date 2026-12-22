package editor

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/funcs"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/source/kafka"
)

// Check each SQL fragment on its own. A complete SELECT can be legal even
// when a field supplied an extra clause or swallowed the following step.
func (field Field) validate(value string) error {
	if field.kafkaOption != "" {
		_, err := kafka.ParseOptions(map[string]string{strings.ToLower(field.kafkaOption): value})
		return err
	}
	switch field.Type {
	case FieldCatalogTable:
		// A name is a table of another pipeline, or of a SQL statement
		// step. It names one table, so it has no dots.
		if TableName(value) && (strings.ContainsAny(value, ".\r\n") || strings.TrimSpace(value) != value) {
			return errors.New("choose a table from the catalog, or write the name of one table")
		}
	case FieldSQL, FieldExpectations, FieldTableOptions, FieldReadOptions:
		return fragment(field, value)
	case FieldTableName:
		if value == "." || value == ".." || strings.ContainsAny(value, "/\\?#%*:\"<>| \t\r\n") {
			return errors.New("invalid table name")
		}
	case FieldChoice:
		if !slices.Contains(field.Choices, value) {
			return fmt.Errorf("choose one of %s", strings.Join(field.Choices, ", "))
		}
	case FieldNumber:
		if _, err := strconv.ParseUint(value, 10, 63); err != nil {
			return errors.New("enter a non-negative whole number")
		}
	case FieldColumns, FieldProjections, FieldAggregates, FieldExpression:
		tokens, err := lexer.Tokenize(field.Name, value)
		if err != nil {
			return err
		}
		for _, part := range tokens {
			if part.IsPunct(";") {
				return token.NewError(field.Name, value, part.Pos, "a field cannot contain a statement separator", "")
			}
		}
		if field.Type == FieldExpression {
			expr, err := parser.ParseExpr(field.Name, value)
			if err != nil {
				return err
			}
			if problem := queryStepProblem(field.Name, value, expr); problem != nil {
				return problem
			}
			// Leave a table function to the binder, which says where it belongs.
			if call, class := nonScalar(expr); call != nil && class == funcs.Aggregate {
				return token.NewError(field.Name, value, call.Pos(),
					"aggregate function "+strings.ToLower(call.Name)+" is not allowed here",
					"total the rows in a Group and total step, then use its result")
			}
			return nil
		}
		items, err := listItems(field.Name, value, tokens)
		if err != nil {
			return err
		}
		for _, entry := range items {
			if problem := queryStepProblem(field.Name, entry.text, entry.item.Expr); problem != nil {
				problem.Pos.Offset += entry.start
				return problem
			}
			if field.Type == FieldProjections {
				if call, _ := nonScalar(entry.item.Expr); call != nil {
					syntax := token.NewError(field.Name, entry.text, call.Pos(), "use only scalar functions in a projection", "")
					syntax.Pos.Offset += entry.start
					return syntax
				}
			}
			if field.Type == FieldColumns {
				if _, column := entry.item.Expr.(*ast.ColumnRef); !column || entry.item.Alias != nil {
					return errors.New("enter a list of column names")
				}
			}
		}
	}
	return nil
}

// fragment checks a field of SQL as written by parsing it in the place
// the editor writes it. An error is placed in the field's own text.
func fragment(field Field, value string) error {
	prefix, suffix := "CREATE MATERIALIZED VIEW t AS\n", ""
	switch {
	case field.Type == FieldSQL && field.Name == "statement":
		prefix = ""
	case field.Type == FieldExpectations:
		prefix, suffix = "CREATE MATERIALIZED VIEW t (", "\n) AS SELECT 1"
	case field.Type == FieldTableOptions:
		prefix, suffix = "CREATE MATERIALIZED VIEW t\n", "\nAS SELECT 1"
	case field.Type == FieldReadOptions:
		prefix, suffix = "CREATE MATERIALIZED VIEW t AS SELECT * FROM read_files('x', ", "\n)"
	}
	if field.Type != FieldSQL && !balanced(value) {
		return errors.New("close each bracket inside this field")
	}
	statement, err := parseOne(prefix + value + suffix)
	if syntax, isSyntax := errors.AsType[*token.Error](err); isSyntax {
		offset := min(max(syntax.Pos.Offset-len(prefix), 0), len(value))
		return &token.Error{File: field.Name, Pos: token.Pos{Offset: offset, Line: 1, Col: offset + 1}, Msg: syntax.Msg, Hint: syntax.Hint}
	}
	if err != nil {
		return err
	}
	create, _ := statement.(*ast.CreateTable)
	switch {
	case field.Type == FieldTableOptions && create.Comment != nil:
		return errors.New("write the comment in the Comment field")
	case field.Type == FieldReadOptions:
		selection, _ := create.Query.Body.(*ast.Select)
		var call *ast.TableFunc
		if selection != nil {
			call, _ = selection.From.(*ast.TableFunc)
		}
		if call == nil || len(call.Args) < 2 {
			return errors.New("write each option as name => value")
		}
		for _, arg := range call.Args[1:] {
			named, ok := arg.(*ast.NamedArg)
			if !ok {
				return errors.New("write each option as name => value")
			}
			switch strings.ToLower(named.Name.Name) {
			case "format", "maxfilesperepoch":
				return errors.New("set " + named.Name.Name + " in its own field")
			}
		}
	}
	return nil
}

// balanced reports whether every bracket in a fragment closes inside it,
// so that the fragment cannot reach out of the place it is written in.
func balanced(value string) bool {
	masked, _, err := maskReferences("field", value)
	if err != nil {
		return true // the parser reports it
	}
	tokens, err := lexer.Tokenize("field", masked)
	if err != nil {
		return true
	}
	depth := 0
	for _, part := range tokens {
		switch {
		case part.IsPunct("("):
			depth++
		case part.IsPunct(")"):
			depth--
		case part.IsPunct(";"):
			return false
		}
		if depth < 0 {
			return false
		}
	}
	return depth == 0
}

// listItem is one item of a list field, with the byte offset of its text.
type listItem struct {
	item  *ast.SelectItem
	text  string
	start int
}

// listItems splits a list field at its top-level commas and parses each
// item. Functions and quoted identifiers may contain commas themselves.
func listItems(name, value string, tokens []token.Token) ([]listItem, error) {
	var items []listItem
	start, depth := 0, 0
	for _, part := range tokens {
		switch {
		case part.IsPunct("("), part.IsPunct("["):
			depth++
		case part.IsPunct(")"), part.IsPunct("]"):
			depth--
		case part.Kind == token.EOF || depth == 0 && part.IsPunct(","):
			fragment := value[start:part.Pos.Offset]
			item, err := parser.ParseSelectItem(name, fragment)
			if syntax, ok := err.(*token.Error); ok {
				syntax.Pos.Offset += start
			}
			if err != nil {
				return nil, err
			}
			items = append(items, listItem{item: item, text: fragment, start: start})
			start = part.End
		}
	}
	return items, nil
}

func queryStepProblem(name, text string, expression ast.Expr) *token.Error {
	found, reason := queryStepExpression(expression)
	if found == nil {
		return nil
	}
	return token.NewError(name, text, found.Pos(), reason+" needs a SQL query step", "write the full SELECT in a SQL query step")
}

// nonScalar returns the first call of a known function that is not scalar,
// and its class. An aggregate would turn a row-by-row step into a grouping
// step. Unknown names are left to the binder, which suggests the right one.
func nonScalar(expr ast.Expr) (*ast.FuncCall, funcs.Class) {
	var found *ast.FuncCall
	var class funcs.Class
	ast.Inspect(expr, func(node ast.Node) bool {
		if call, ok := node.(*ast.FuncCall); ok && found == nil {
			if function, known := funcs.Lookup(call.Name); known && function.Class != funcs.Scalar {
				found, class = call, function.Class
			}
		}
		return found == nil
	})
	return found, class
}

// Browser selections and String.slice use UTF-16 code units.
func units(value string) int {
	return len(utf16.Encode([]rune(value)))
}

func fieldProblem(node *Node, field Field, err error) Problem {
	problem := Problem{Severity: SeverityError, Phase: PhaseDocument, Node: node.NodeID, Field: field.Name, Message: err.Error()}
	var syntax *token.Error
	if errors.As(err, &syntax) {
		problem.Phase, problem.Message, problem.Suggestion = PhaseParse, syntax.Msg, syntax.Hint
		start := units(node.Fields[field.Name][:syntax.Pos.Offset])
		problem.Span = []int{start, start}
	}
	return problem
}
