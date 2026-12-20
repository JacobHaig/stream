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

// onlyCodeField returns the step's one filled-in field of typed SQL, or ""
// when it has none or several.
func (node *Node) onlyCodeField() string {
	found := ""
	for _, field := range Kinds[node.Kind].Fields {
		if node.Field(field.Name) == "" {
			continue
		}
		switch field.Type {
		case FieldExpression, FieldColumn, FieldColumns, FieldProjections, FieldAggregates, FieldSQL, FieldExpectations, FieldTableOptions:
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
		// The planner places a column named in generated text, such as
		// * EXCEPT (c), on that text. Underline the field that named it.
		if field := columnFieldNaming(node, problem.Column); field != "" && len(problem.Span) == 0 {
			problem.Field, problem.Span = field, []int{0, units(node.Fields[field])}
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
			problem.Suggestion = joinSide(node, problem.Column, result, wired[node.NodeID])
		case node.Kind == "streaming_table" && problem.Phase == PhaseBind && len(wired[node.NodeID]) == 1 && retracts[wired[node.NodeID][0]]:
			problem.Suggestion = "change this output to a materialized view, which can take rows back"
		}
	}
}

// columnFieldNaming returns the one-column field of a step that names
// this column, or "".
func columnFieldNaming(node *Node, column string) string {
	if column == "" {
		return ""
	}
	for _, field := range Kinds[node.Kind].Fields {
		if field.Type == FieldColumn && strings.EqualFold(node.Field(field.Name), column) {
			return field.Name
		}
	}
	return ""
}

// warnRenamed warns where a step gives two columns one name. A stored
// table renames the second, such as amount_2, which nobody asked for, and
// a later step that names either one is refused as ambiguous.
func (document *Document) warnRenamed(result *Result, wired map[string][]string) {
	for _, node := range document.Nodes {
		state := result.Nodes[node.NodeID]
		if state == nil || state.State != StateOK {
			continue
		}
		inputs := make([][]Column, 0, len(wired[node.NodeID]))
		for _, input := range wired[node.NodeID] {
			if upstream := result.Nodes[input]; upstream != nil {
				inputs = append(inputs, upstream.Columns)
			}
		}
		switch {
		case Kinds[node.Kind].names != "" && len(inputs) == 1 && len(state.Columns) > 0:
			// The step writes the column it names last, so a stored
			// table gives that column another name if the name is taken.
			field := Kinds[node.Kind].names
			name := node.Field(field)
			given := state.Columns[len(state.Columns)-1].Name
			if given == name {
				continue
			}
			result.Problems = append(result.Problems, Problem{Severity: SeverityWarning, Phase: PhaseBind,
				Node: node.NodeID, Field: field, Span: []int{0, units(node.Fields[field])}, Column: name,
				Message:    "a column called " + name + " already reaches this step, so there are two; a table stores the new one as " + given,
				Suggestion: "choose another name, or use SQL expressions to change " + name})
		case node.Kind == "join" && len(inputs) == 2 && len(state.Columns) == len(inputs[0])+len(inputs[1]):
			var shared, given []string
			for index, column := range inputs[1] {
				if renamed := state.Columns[len(inputs[0])+index].Name; renamed != column.Name {
					shared, given = append(shared, column.Name), append(given, renamed)
				}
			}
			if len(shared) == 0 {
				continue
			}
			twice := "two of each"
			if len(shared) == 1 {
				twice = "two"
			}
			result.Problems = append(result.Problems, Problem{Severity: SeverityWarning, Phase: PhaseBind, Node: node.NodeID,
				Message: "both inputs have " + andList(shared) + ", so the result has " + twice +
					"; a table stores the right input's as " + andList(given),
				Suggestion: "keep or rename the columns you need with Pick columns or SQL expressions after the join"})
		}
	}
}

func andList(names []string) string {
	if len(names) == 1 {
		return names[0]
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

// joinSide suggests the qualified name of a column that a join condition
// named with an unknown qualifier, such as l.country, when the inputs
// make clear which side it means.
func joinSide(join *Node, column string, result *Result, inputs []string) string {
	dot := strings.LastIndexByte(column, '.')
	aliases := []string{join.alias("left_alias"), join.alias("right_alias")}
	if dot < 0 || len(inputs) != 2 || aliases[0] == "" || aliases[1] == "" {
		return ""
	}
	qualifier, name := column[:dot], column[dot+1:]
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
		return ast.QuoteIdent(aliases[sides[0]]) + "." + ast.QuoteIdent(name)
	case len(sides) == 2 && strings.HasPrefix(strings.ToLower(qualifier), "l"):
		return ast.QuoteIdent(aliases[0]) + "." + ast.QuoteIdent(name)
	case len(sides) == 2 && strings.HasPrefix(strings.ToLower(qualifier), "r"):
		return ast.QuoteIdent(aliases[1]) + "." + ast.QuoteIdent(name)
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
