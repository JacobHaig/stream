package editor

import (
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// This file makes a problem easier to act on after it has been found:
// it places it at the field it concerns, widens a caret to the word it
// points at and adds a suggestion the editor can offer. It never changes
// a message (§6, rule 3).

// onlyCodeField returns the kind's one field of typed SQL, or "" when it
// has none or several.
func (kind *Kind) onlyCodeField() string {
	found := ""
	for _, field := range kind.Fields {
		switch field.Type {
		case FieldExpression, FieldColumns, FieldProjections, FieldAggregates:
			if found != "" {
				return ""
			}
			found = field.Name
		}
	}
	return found
}

// sharpen runs once every step has been checked, when the columns of
// each healthy step are known.
func (document *Document) sharpen(result *Result, wired map[string][]string) {
	retracts := map[string]bool{}
	if order, cycles := document.orderAndCycles(); len(cycles) == 0 {
		retracts = document.retracting(order)
	}
	for index := range result.Problems {
		problem := &result.Problems[index]
		node := document.Lookup(problem.Node)
		if node == nil {
			continue
		}
		text := node.Fields[problem.Field]
		if problem.Field != "" && len(problem.Span) == 2 && problem.Span[0] == problem.Span[1] {
			problem.Span[1] += wordUnits(text, problem.Span[0])
		}
		if problem.Suggestion != "" {
			continue
		}
		switch {
		case node.Kind == "join" && problem.Field == "on" && problem.Column != "":
			problem.Suggestion = joinSide(problem.Column, result, wired[node.NodeID])
		case node.Kind == "streaming_table" && problem.Phase == PhaseBind && len(wired[node.NodeID]) == 1 && retracts[wired[node.NodeID][0]]:
			problem.Suggestion = "change this output to a materialized view, which can take rows back"
		}
	}
}

// joinSide suggests the qualified name of a column that a join condition
// named with an unknown qualifier, such as l.country, when the inputs
// make clear which side it means.
func joinSide(column string, result *Result, inputs []string) string {
	dot := strings.LastIndexByte(column, '.')
	if dot < 0 || len(inputs) != 2 {
		return ""
	}
	qualifier, name := column[:dot], column[dot+1:]
	aliases := []string{"left_rows", "right_rows"}
	var sides []int
	for side, input := range inputs {
		if strings.EqualFold(qualifier, aliases[side]) {
			return ""
		}
		if upstream := result.Nodes[input]; upstream != nil {
			for _, known := range upstream.Columns {
				if known.Name == name {
					sides = append(sides, side)
					break
				}
			}
		}
	}
	switch {
	case len(sides) == 1:
		return aliases[sides[0]] + "." + ast.QuoteIdent(name)
	case len(sides) == 2 && strings.HasPrefix(strings.ToLower(qualifier), "l"):
		return aliases[0] + "." + ast.QuoteIdent(name)
	case len(sides) == 2 && strings.HasPrefix(strings.ToLower(qualifier), "r"):
		return aliases[1] + "." + ast.QuoteIdent(name)
	}
	return ""
}

// wordUnits returns the length, in UTF-16 units, of the name or * that
// starts at a UTF-16 offset in a field's text, so that a caret becomes an
// underline. A qualified name such as left_rows.amount counts as one. It
// returns 0 for anything else, where an underline would only guess.
func wordUnits(text string, position int) int {
	start := byteOffset(text, position)
	if start < 0 {
		return 0
	}
	tokens, err := lexer.Tokenize("", text)
	if err != nil {
		return 0
	}
	for index, part := range tokens {
		if part.Pos.Offset != start {
			continue
		}
		end := part.End
		switch {
		case part.IsPunct("*"):
		case isName(part):
			for index+2 < len(tokens) && tokens[index+1].IsPunct(".") && isName(tokens[index+2]) &&
				tokens[index+1].Pos.Offset == end && tokens[index+2].Pos.Offset == tokens[index+1].End {
				index += 2
				end = tokens[index].End
			}
		default:
			return 0
		}
		return units(text[start:end])
	}
	return 0
}

func isName(part token.Token) bool { return part.Kind == token.Word || part.Kind == token.QuotedIdent }

// byteOffset converts a UTF-16 offset into a byte offset, or -1 when it
// is not at the start of a character in the text.
func byteOffset(text string, position int) int {
	counted := 0
	for offset, char := range text {
		if counted == position {
			return offset
		}
		if counted > position {
			return -1
		}
		counted += units(string(char))
	}
	if counted == position {
		return len(text)
	}
	return -1
}

// duplicateNames finds two columns with one name in a step's own lists.
// The planner would quietly call the second one name_2, which nobody asked
// for and which makes a later step's reference ambiguous.
func duplicateNames(node *Node) []Problem {
	var fields []string
	hint := "give one of them another name with AS"
	switch node.Kind {
	case "select":
		fields, hint = []string{"columns"}, "pick each column once"
	case "project":
		fields = []string{"projections"}
	case "aggregate":
		fields = []string{"keys", "aggregates"}
	default:
		return nil
	}
	seen := map[string]string{} // a name, and the field it was first seen in
	var problems []Problem
	for _, fieldName := range fields {
		value := node.Fields[fieldName]
		tokens, err := lexer.Tokenize(fieldName, value)
		if err != nil {
			return nil
		}
		items, err := listItems(fieldName, value, tokens)
		if err != nil {
			return nil
		}
		for _, entry := range items {
			name := entry.item.Alias
			if name == nil {
				column, isColumn := entry.item.Expr.(*ast.ColumnRef)
				if !isColumn || len(column.Parts) == 0 {
					continue
				}
				name = column.Parts[len(column.Parts)-1]
			}
			first, repeated := seen[name.Name]
			if !repeated {
				seen[name.Name] = fieldName
				continue
			}
			start := units(value[:entry.start+name.NamePos.Offset])
			problem := Problem{Severity: SeverityError, Phase: PhaseDocument, Node: node.NodeID, Field: fieldName,
				Span: []int{start, start + wordUnits(value, start)}, Message: "two columns are called " + name.Name, Suggestion: hint}
			if node.Kind == "aggregate" && first == "keys" {
				problem.Suggestion = "give the total another name with AS"
			}
			problems = append(problems, problem)
		}
	}
	return problems
}
