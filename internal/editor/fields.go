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
			_, err := parser.ParseExpr(field.Name, value)
			return err
		}
		// Split only at top-level commas. Functions and quoted identifiers
		// may contain commas themselves.
		start, depth := 0, 0
		for _, part := range tokens {
			switch {
			case part.IsPunct("("), part.IsPunct("["):
				depth++
			case part.IsPunct(")"), part.IsPunct("]"):
				depth--
			case part.Kind == token.EOF || depth == 0 && part.IsPunct(","):
				fragment := value[start:part.Pos.Offset]
				item, err := parser.ParseSelectItem(field.Name, fragment)
				if err == nil && field.Type == FieldProjections {
					err = scalarProjection(field.Name, fragment, item.Expr)
				}
				if syntax, ok := err.(*token.Error); ok {
					syntax.Pos.Offset += start
				}
				if err != nil {
					return err
				}
				if field.Type == FieldColumns {
					if _, column := item.Expr.(*ast.ColumnRef); !column || item.Alias != nil {
						return errors.New("enter a list of column names")
					}
				}
				start = part.End
			}
		}
	}
	return nil
}

// An aggregate would turn a row-by-row projection into a grouping step.
// Leave unknown names to the binder so it can suggest the right function.
func scalarProjection(field, fragment string, expr ast.Expr) error {
	var err error
	ast.Inspect(expr, func(node ast.Node) bool {
		if call, ok := node.(*ast.FuncCall); ok && err == nil {
			if function, known := funcs.Lookup(call.Name); known && function.Class != funcs.Scalar {
				err = token.NewError(field, fragment, call.Pos(), "use only scalar functions in a projection", "")
			}
		}
		return err == nil
	})
	return err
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
