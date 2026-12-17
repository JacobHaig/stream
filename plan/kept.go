package plan

import (
	"iter"
	"slices"
	"strings"
)

// LetsInMore reports whether a table can give rows under the definition
// after that it did not give under the definition before. Both are a
// TableInfo.Definition. It is false only if the query is the same and every
// rule that kept rows out still does. A rule that drops a row and one that
// quarantines it keep out the same rows.
//
// A table that keeps its stored rows over such a change (RefreshNewDataOnly)
// can later be told to take out a row that it never had.
func LetsInMore(before, after string) bool {
	if QueryChanged(before, after) {
		return true
	}
	_, rulesBefore := definitionParts(before)
	_, rulesAfter := definitionParts(after)
	return slices.ContainsFunc(rulesBefore, func(rule string) bool { return !slices.Contains(rulesAfter, rule) })
}

// QueryChanged reports whether two definitions of a table (see
// TableInfo.Definition) differ in more than their rules and gates.
func QueryChanged(before, after string) bool {
	queryBefore, _ := definitionParts(before)
	queryAfter, _ := definitionParts(after)
	return queryBefore != queryAfter
}

// GateCount returns how many gates a definition of a table has (see
// TableInfo.Definition).
func GateCount(definition string) int {
	count := 0
	for line := range definitionLines(definition) {
		if strings.HasPrefix(line, "GATE ") {
			count++
		}
	}
	return count
}

// definitionLines splits only between clauses. The printer doubles quotes
// inside strings and identifiers, so each escaped pair leaves quote unchanged.
func definitionLines(text string) iter.Seq[string] {
	return func(yield func(string) bool) {
		start := 0
		var quote rune
		for index, char := range text {
			if quote != 0 {
				if char == quote {
					quote = 0
				}
				continue
			}
			switch char {
			case '\'', '`':
				quote = char
			case '\n':
				if !yield(text[start:index]) {
					return
				}
				start = index + 1
			}
		}
		yield(text[start:])
	}
}

// definitionParts splits the text definition writes: everything but the
// rules and gates, and the rules that keep rows out, each without what it
// does with them.
func definitionParts(text string) (query string, keepsOut []string) {
	var rest []string
	for line := range definitionLines(text) {
		rule, action, _ := cutLast(line, " ON VIOLATION ")
		switch {
		case strings.HasPrefix(line, "GATE "):
		case strings.HasPrefix(line, "EXPECT "):
			if action == Drop.String() || action == Quarantine.String() {
				_, condition, _ := strings.Cut(rule, ": ")
				keepsOut = append(keepsOut, "EXPECT "+condition)
			}
		case strings.HasPrefix(line, "CONTRACT "):
			if _, allows, onEntry := strings.Cut(action, " ON ENTRY"); onEntry {
				keepsOut = append(keepsOut, rule+allows)
			}
		default:
			rest = append(rest, line)
		}
	}
	return strings.Join(rest, "\n"), keepsOut
}

func cutLast(text, separator string) (before, after string, found bool) {
	if index := strings.LastIndex(text, separator); index >= 0 {
		return text[:index], text[index+len(separator):], true
	}
	return text, "", false
}
