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
	reader.insertAt(field, reader.at(pos)[0].End)
}

// insertAt is where an optional field that is not there is added.
func (reader *sqlReader) insertAt(field string, offset int) {
	reader.part.steps[len(reader.part.steps)-1].ranges[field+" clause"] = []byteRange{{offset, offset}}
}

func (reader *sqlReader) markRange(field string, written byteRange) {
	ranges := reader.part.steps[len(reader.part.steps)-1].ranges
	ranges[field] = append(ranges[field], written)
}

// bracketed returns what is between a bracket and the one that closes it.
func (reader *sqlReader) bracketed(open ast.Pos) (byteRange, bool) {
	tokens := reader.at(open)
	depth := 0
	for index, item := range tokens {
		switch {
		case item.Kind == token.EOF:
			return byteRange{}, false
		case item.IsPunct("("):
			depth++
		case item.IsPunct(")"):
			depth--
			if depth == 0 {
				if index < 2 {
					return byteRange{}, false
				}
				return byteRange{tokens[1].Pos.Offset, tokens[index-1].End}, true
			}
		}
	}
	return byteRange{}, false
}

// outputShape is where the parts of a CREATE that the output step holds
// are in the text. A range that is not there is zero.
type outputShape struct {
	create             *ast.CreateTable
	sink               *Node
	nameEnd            int
	brackets, elements byteRange // the brackets after the name, and what is in them
	comment            byteRange // COMMENT and its string
	options            byteRange // the other clauses before AS
	query              int       // where the query starts
}

func (shape *outputShape) afterBrackets() int {
	if shape.brackets.end > 0 {
		return shape.brackets.end
	}
	return shape.nameEnd
}

// declarations finds the parts of a CREATE between the table's name and
// AS. It returns nil when the comment comes between two table options,
// because the output step could not write them back in that order.
func (reader *sqlReader) declarations(create *ast.CreateTable) *outputShape {
	items := reader.at(create.Name.Pos())
	shape := &outputShape{create: create, nameEnd: items[0].End}
	rest := items[1:]
	if len(rest) > 0 && rest[0].IsPunct("(") {
		inside, closed := reader.bracketed(rest[0].Pos)
		if !closed {
			return nil
		}
		open := rest[0].Pos.Offset
		for rest[0].Pos.Offset < inside.end {
			rest = rest[1:]
		}
		// rest[0] is the bracket that closes the list.
		shape.elements = inside
		shape.brackets = byteRange{open, rest[0].End}
		rest = rest[1:]
	}
	start, end, depth := -1, -1, 0
	for index := 0; index < len(rest); index++ {
		item := rest[index]
		switch {
		case item.Kind == token.EOF || item.IsPunct(";"):
			return nil
		case depth == 0 && item.Is("AS"):
			if rest[index+1].Kind == token.EOF {
				return nil
			}
			shape.query = rest[index+1].Pos.Offset
			if start >= 0 {
				shape.options = byteRange{start, end}
			}
			if shape.comment.end > 0 && start >= 0 && start < shape.comment.start && end > shape.comment.end {
				return nil
			}
			return shape
		case depth == 0 && item.Is("COMMENT") && index+1 < len(rest):
			shape.comment = byteRange{item.Pos.Offset, rest[index+1].End}
			index++
			continue
		case item.IsPunct("("):
			depth++
		case item.IsPunct(")"):
			depth--
		}
		if start < 0 {
			start = item.Pos.Offset
		}
		end = item.End
	}
	return nil
}

// declared records where the output's own fields are, and where each one
// that is not there would be added.
func (reader *sqlReader) declared(shape *outputShape) {
	if shape.create.Comment == nil {
		reader.insertAt("comment", shape.afterBrackets())
	} else {
		reader.optional("comment", shape.create.Comment.Pos(), 1)
	}
	if shape.elements.end > 0 {
		reader.markRange("expectations", shape.elements)
		reader.markRange("expectations clause", shape.brackets)
	} else {
		reader.insertAt("expectations", shape.nameEnd)
	}
	if shape.options.end > 0 {
		reader.markRange("options", shape.options)
		reader.markRange("options clause", shape.options)
	} else if shape.comment.end > 0 {
		reader.insertAt("options", shape.comment.end)
	} else {
		reader.insertAt("options", shape.afterBrackets())
	}
}

// readOptionRanges records where the other read_files options are. They
// can be changed in place when they are the last arguments, which is
// where the editor writes them; elsewhere a change writes the statement
// again.
func (reader *sqlReader) readOptionRanges(call *ast.TableFunc, written [][]token.Token) {
	last := argumentTokens(reader.at(call.Args[len(call.Args)-1].Pos()))
	if len(last) == 0 {
		return
	}
	if len(written) == 0 {
		reader.insertAt("options", last[len(last)-1].End)
		return
	}
	if written[len(written)-1][0] != last[0] {
		return
	}
	for index := 1; index < len(written); index++ {
		between := reader.tokens[len(reader.tokens)-len(reader.at(written[index-1][0].Pos))+len(written[index-1])]
		if !between.IsPunct(",") || between.End > written[index][0].Pos.Offset {
			return
		}
	}
	first := len(reader.tokens) - len(reader.at(written[0][0].Pos))
	if first == 0 || !reader.tokens[first-1].IsPunct(",") {
		return
	}
	end := written[len(written)-1][len(written[len(written)-1])-1].End
	reader.markRange("options", byteRange{written[0][0].Pos.Offset, end})
	reader.markRange("options clause", byteRange{reader.tokens[first-1].Pos.Offset, end})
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

func (reader *sqlReader) joinRanges(join *ast.Join, leftAlias, rightAlias *ast.Ident) {
	if join.On != nil {
		reader.mark("on", onTokens(reader.at(join.Right.Pos())))
	}
	if len(join.Using) > 0 {
		first := reader.at(join.Using[0].Pos())
		reader.mark("using", first[:len(first)-len(reader.at(join.Using[len(join.Using)-1].Pos()))+1])
	}
	if leftAlias != nil {
		reader.single("left_alias", leftAlias.Pos())
	}
	if rightAlias != nil {
		reader.single("right_alias", rightAlias.Pos())
	}
	// The join type is the words between the left side and JOIN.
	index := len(reader.tokens) - len(reader.at(join.Right.Pos())) - 1
	if index < 1 || !reader.tokens[index].Is("JOIN") {
		return
	}
	first := index
	for first > 0 && slices.ContainsFunc(joinTypeWords, reader.tokens[first-1].Is) {
		first--
	}
	if first < index {
		reader.mark("kind", reader.tokens[first:index])
	}
}

// joinTypeWords are the words that can stand before JOIN.
var joinTypeWords = []string{"INNER", "LEFT", "RIGHT", "FULL", "OUTER", "SEMI", "ANTI", "CROSS"}

// onTokens returns the condition after the first ON at its own depth. It
// ends where the next join or clause starts, so that a chain of joins
// gives each join its own condition.
func onTokens(tokens []token.Token) []token.Token {
	start, depth := -1, 0
	for index, item := range tokens {
		if depth == 0 {
			ends := item.Kind == token.EOF || item.IsPunct(";") || item.IsPunct(")") || item.IsPunct(",") ||
				slices.ContainsFunc(clauseWords, item.Is) ||
				slices.ContainsFunc(joinTypeWords, item.Is) && !(index+1 < len(tokens) && tokens[index+1].IsPunct("("))
			switch {
			case start >= 0 && ends:
				return tokens[start:index]
			case ends && (item.Kind == token.EOF || item.IsPunct(";") || item.IsPunct(")")):
				return nil
			case start < 0 && item.Is("ON"):
				start = index + 1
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

// clauseWords start a clause that ends a join condition.
var clauseWords = []string{"JOIN", "NATURAL", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "WINDOW", "QUALIFY"}

// sinkKey names an output across edits: an output step by its table's
// name, a SQL statement step by what it defines. It is "" when there is
// nothing to go by.
func sinkKey(kind string, fields map[string]string) string {
	if kind != "sql_statement" {
		return fields["name"]
	}
	if name := statementName(fields["statement"]); name != "" {
		return "statement:" + name
	}
	return ""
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
	rank  int
}

// A change in topology needs a new statement. Otherwise replace just the
// changed fields, including both copies of an aggregate key.
func replacements(old, next *sourceStatement, fresh string) []replacement {
	reprint := []replacement{{byteRange{old.start, old.end}, fresh[next.start:next.end], 0}}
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
				if span.start == span.end {
					value = insertPrefix[field] + value
				}
				edits = append(edits, replacement{span, value, fieldRank[field]})
			}
		}
		for field := range before.fields {
			if _, ok := after.fields[field]; !ok {
				return reprint
			}
		}
	}
	slices.SortFunc(edits, func(left, right replacement) int {
		return cmp.Or(cmp.Compare(left.start, right.start), cmp.Compare(left.rank, right.rank))
	})
	return edits
}

// insertPrefix separates an added clause from the text before it.
var insertPrefix = map[string]string{"comment": " ", "expectations": " ", "options": "\n"}

// fieldRank orders clauses added at one place in the order SQL wants
// them: the table's brackets, its comment, its options; and the read_files
// limit before its other options. Add Kafka options in palette order.
var fieldRank = map[string]int{
	"expectations": 1, "max_files": 1, "comment": 2, "options": 3,
	"max_records": 1, "max_bytes": 2, "include_headers": 3,
}

// Narrow a changed field to its differing tokens, keeping comments and
// whitespace around unchanged tokens. Never silently discard a comment.
// A {{name}} or {{secret:name}} reference is read as one token, and
// compared by its text as written.
func (edit replacement) apply(original string) (string, error) {
	tokens := func(text string) ([]token.Token, error) {
		masked, _, err := maskReferences("", text)
		if err != nil {
			return nil, err
		}
		return lexer.Tokenize("", masked)
	}
	before, err := tokens(original)
	if err != nil {
		return "", err
	}
	after, err := tokens(edit.value)
	if err != nil {
		return "", err
	}
	same := func(left, right token.Token) bool {
		leftText, rightText := original[left.Pos.Offset:left.End], edit.value[right.Pos.Offset:right.End]
		return left.Kind == right.Kind && (leftText == rightText || left.Kind == token.Word && token.IsReserved(leftText) && strings.EqualFold(leftText, rightText))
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
		step := part.steps[len(part.steps)-1]
		return sinkKey(step.kind, step.fields)
	}
	originalIDs := make(map[string]bool, len(source.statements))
	for _, part := range source.statements {
		originalIDs[part.sink] = true
	}
	retained := make(map[string]bool, len(sinks))
	unmatched := make(map[string]string)
	for index, sink := range sinks {
		retained[sink] = true
		if key := name(fresh.statements[index]); !originalIDs[sink] && key != "" {
			unmatched[key] = sink
		}
	}
	byID := map[string]*sourceStatement{}
	headers := map[*sourceStatement]int{}
	trailer := 0
	for _, part := range source.statements {
		sink := part.sink
		if !retained[sink] {
			sink = ""
			if key := name(part); key != "" {
				sink = unmatched[key]
			}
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
