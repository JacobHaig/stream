package editor

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/funcs"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// Check each SQL fragment on its own. A complete SELECT can be legal even
// when a field supplied an extra clause or swallowed the following step.
func (field Field) validate(value string) error {
	switch field.Type {
	case FieldCatalogTable:
		// Match the SQL binder's location rules. A quoted bare name still
		// refers to a table in this pipeline.
		path := filepath.ToSlash(value)
		if !strings.Contains(value, "://") && !filepath.IsAbs(value) &&
			!strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "./") {
			return errors.New("choose a table location from the catalog")
		}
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
