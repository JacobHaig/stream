package editor

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// The source belongs to the server. Neither browser fields nor layout files
// can supply SQL to splice into a project. Every range is half open, in bytes.
type sourceFile struct {
	text       string
	statements []*sourceStatement
}

type sourceStatement struct {
	sink       string
	start, end int
	steps      []sourceStep // postorder, including a leaf for each table reference
}

type sourceStep struct {
	kind   string
	fields map[string]string
	ranges map[string][]byteRange // GROUP BY keys occur twice
}

type byteRange struct{ start, end int }

func (reader *sqlReader) at(pos ast.Pos) []token.Token {
	index := sort.Search(len(reader.tokens), func(index int) bool { return reader.tokens[index].Pos.Offset >= pos.Offset })
	return reader.tokens[index:]
}

func (reader *sqlReader) mark(field string, tokens []token.Token) {
	if len(tokens) == 0 {
		return
	}
	ranges := reader.part.steps[len(reader.part.steps)-1].ranges
	ranges[field] = append(ranges[field], byteRange{tokens[0].Pos.Offset, tokens[len(tokens)-1].End})
}

func (reader *sqlReader) single(field string, pos ast.Pos) {
	reader.mark(field, reader.at(pos)[:1])
}

// Optional fields include their keyword or separator when added or removed.
func (reader *sqlReader) optional(field string, pos ast.Pos, prefix int) {
	reader.single(field, pos)
	index := len(reader.tokens) - len(reader.at(pos))
	reader.mark(field+" clause", reader.tokens[index-prefix:index+1])
}

func (reader *sqlReader) insertAfter(field string, pos ast.Pos) {
	offset := reader.at(pos)[0].End
	reader.part.steps[len(reader.part.steps)-1].ranges[field+" clause"] = []byteRange{{offset, offset}}
}

// AST positions point at first tokens. Find the other end of a clause at
// its own nesting depth, so a subquery, string or comment cannot end it.
func clauseTokens(tokens []token.Token, keyword string) []token.Token {
	start, depth := -1, 0
	for index, item := range tokens {
		if depth == 0 {
			if item.Kind == token.EOF || item.IsPunct(";") || item.IsPunct(")") || item.Is("FROM") || item.Is("WHERE") || item.Is("GROUP") {
				if start >= 0 {
					return tokens[start:index]
				}
				if item.Kind == token.EOF || item.IsPunct(";") || item.IsPunct(")") {
					break
				}
			}
			if item.Is(keyword) {
				start = index + 1
				// The modifier belongs to the SELECT, outside the editable list.
				if keyword == "SELECT" && start < len(tokens) && (tokens[start].Is("DISTINCT") || tokens[start].Is("ALL")) {
					start++
				}
			}
		}
		if item.IsPunct("(") {
			depth++
		}
		if item.IsPunct(")") {
			depth--
		}
	}
	return nil
}

func (reader *sqlReader) clause(selection *ast.Select, keyword, field string) {
	reader.mark(field, clauseTokens(reader.at(selection.Pos()), keyword))
}

func (reader *sqlReader) addColumnRanges(selection *ast.Select, alias ast.Pos) {
	items := clauseTokens(reader.at(selection.Pos()), "SELECT")
	if len(items) < 4 {
		return
	}
	end := len(items) - 1
	if items[end-1].Is("AS") {
		end--
	}
	reader.mark("expression", items[2:end])
	reader.single("name", alias)
}

func (reader *sqlReader) aggregateRanges(selection *ast.Select, keys int) {
	tokens := reader.at(selection.Pos())
	items := clauseTokens(tokens, "SELECT")
	for index, item := range items {
		if item.IsPunct(",") {
			keys--
			if keys == 0 {
				reader.mark("keys", items[:index])
				reader.mark("aggregates", items[index+1:])
				break
			}
		}
	}
	reader.mark("keys", clauseTokens(tokens, "BY"))
}

func (reader *sqlReader) joinRanges(join *ast.Join) {
	reader.mark("on", clauseTokens(reader.at(join.Right.Pos()), "ON"))
	for _, item := range reader.at(join.Left.Pos()) {
		if item.Pos.Offset >= join.Right.Pos().Offset {
			break
		}
		if item.Is("LEFT") || item.Is("RIGHT") || item.Is("FULL") || item.Is("INNER") {
			reader.single("kind", item.Pos)
		}
	}
}

func (source *sourceFile) sameSteps(other *sourceFile) bool {
	return slices.EqualFunc(source.statements, other.statements, func(left, right *sourceStatement) bool {
		return slices.EqualFunc(left.steps, right.steps, func(before, after sourceStep) bool {
			return before.kind == after.kind && maps.Equal(before.fields, after.fields)
		})
	})
}

type replacement struct {
	byteRange
	value string
}

// A change in topology needs a new statement. Otherwise replace just the
// changed fields, including both copies of an aggregate key.
func replacements(old, next *sourceStatement, fresh string) []replacement {
	reprint := []replacement{{byteRange{old.start, old.end}, fresh[next.start:next.end]}}
	if len(old.steps) != len(next.steps) {
		return reprint
	}
	var edits []replacement
	for index, before := range old.steps {
		after := next.steps[index]
		if before.kind != after.kind {
			return reprint
		}
		for field, value := range after.fields {
			if value == before.fields[field] {
				continue
			}
			spans, updated := before.ranges[field], after.ranges[field]
			if len(spans) == 0 || len(updated) == 0 {
				spans, updated = before.ranges[field+" clause"], after.ranges[field+" clause"]
			}
			if len(spans) == 0 || len(spans) != len(updated) {
				return reprint
			}
			for pos, span := range spans {
				target := updated[pos]
				value := fresh[target.start:target.end]
				if field == "comment" && span.start == span.end {
					value = " " + value
				}
				edits = append(edits, replacement{span, value})
			}
		}
		for field := range before.fields {
			if _, ok := after.fields[field]; !ok {
				return reprint
			}
		}
	}
	slices.SortFunc(edits, func(left, right replacement) int { return cmp.Compare(left.start, right.start) })
	return edits
}

// Narrow a changed field to its differing tokens, keeping comments and
// whitespace around unchanged tokens. Never silently discard a comment.
func (edit replacement) apply(original string) (string, error) {
	before, err := lexer.Tokenize("", original)
	if err != nil {
		return "", err
	}
	after, err := lexer.Tokenize("", edit.value)
	if err != nil {
		return "", err
	}
	same := func(left, right token.Token) bool {
		return left.Kind == right.Kind && (left.Text == right.Text || left.Kind == token.Word && token.IsReserved(left.Text) && strings.EqualFold(left.Text, right.Text))
	}
	first := 0
	last, end := len(before)-2, len(after)-2
	for first <= last && first <= end && same(before[first], after[first]) {
		first++
	}
	for first <= last && first <= end && same(before[last], after[end]) {
		last--
		end--
	}
	if first > last || first > end {
		first, last, end = 0, len(before)-2, len(after)-2
	}
	for index := first; index < last; index++ {
		if strings.TrimSpace(original[before[index].End:before[index+1].Pos.Offset]) != "" {
			return "", fmt.Errorf("this change would remove an SQL comment. Edit the statement in a text editor")
		}
	}
	if last < 0 || end < 0 {
		return edit.value, nil
	}
	return original[:before[first].Pos.Offset] + edit.value[after[first].Pos.Offset:after[end].End] + original[before[last].End:], nil
}

func (source *sourceFile) render(pipeline string, sinks []string, fresh *sourceFile) (string, error) {
	// Without the saved layout, a reload can assign different IDs. Match
	// by the unique output name only after reserving every exact ID.
	name := func(part *sourceStatement) string {
		return part.steps[len(part.steps)-1].fields["name"]
	}
	originalIDs := make(map[string]bool, len(source.statements))
	for _, part := range source.statements {
		originalIDs[part.sink] = true
	}
	retained := make(map[string]bool, len(sinks))
	unmatched := make(map[string]string)
	for index, sink := range sinks {
		retained[sink] = true
		if !originalIDs[sink] {
			unmatched[name(fresh.statements[index])] = sink
		}
	}
	byID := map[string]*sourceStatement{}
	headers := map[*sourceStatement]int{}
	trailer := 0
	for _, part := range source.statements {
		sink := part.sink
		if !retained[sink] {
			sink = unmatched[name(part)]
		}
		// Deleted statements never reach the field replacement checks.
		// Include the leading text that would disappear with the output.
		if sink == "" {
			removed := source.text[trailer:part.end]
			tokens, err := lexer.Tokenize("", removed)
			if err != nil {
				return "", err
			}
			cursor := 0
			for _, item := range tokens {
				if strings.TrimSpace(removed[cursor:item.Pos.Offset]) != "" {
					return "", fmt.Errorf("removing this output would delete an SQL comment. Edit the statement in a text editor")
				}
				cursor = item.End
			}
		}
		byID[sink] = part
		headers[part] = trailer
		trailer = part.end
	}
	var out strings.Builder
	for index, sink := range sinks {
		next := fresh.statements[index]
		old := byID[sink]
		if out.Len() > 0 && !strings.HasSuffix(out.String(), ";") {
			out.WriteByte(';')
		}
		if old == nil {
			if out.Len() > 0 {
				out.WriteString("\n\n")
			}
			out.WriteString(fresh.text[next.start:next.end])
			continue
		}
		cursor := headers[old]
		for _, edit := range replacements(old, next, fresh.text) {
			if edit.start < cursor {
				return "", fmt.Errorf("overlapping SQL fields: %w", errUnsupportedShape)
			}
			out.WriteString(source.text[cursor:edit.start])
			value, err := edit.apply(source.text[edit.start:edit.end])
			if err != nil {
				return "", &DocumentError{Node: old.sink, Message: err.Error()}
			}
			out.WriteString(value)
			cursor = edit.end
		}
		out.WriteString(source.text[cursor:old.end])
	}
	out.WriteString(source.text[trailer:])
	// Check that no boundary edit changed the meaning of another field.
	round, err := FromSQL(pipeline, out.String())
	if err != nil {
		return "", err
	}
	if !round.original.sameSteps(fresh) {
		return "", fmt.Errorf("the edited SQL does not match the canvas: %w", errUnsupportedShape)
	}
	return out.String(), nil
}
