// Package allowed holds every short name the check must let through. The
// test reads this folder and expects no finding at all, so a name added here
// is a claim that it reads clearly on its own.
package allowed

import "sync"

// counter steps a three-clause for loop. i and j mean "where the loop is".
func counter(limit int) int {
	total := 0
	for i := 0; i < limit; i++ {
		total += i
	}
	for i, j := 0, limit; i < j; i, j = i+1, j-1 {
		total += i + j
	}
	return total
}

// indexes ranges over things that number their items, so the key is an index.
func indexes(names []string, fixed [4]int, text string, limit int) int {
	total := 0
	for i := range names {
		total += i
	}
	for i, name := range names {
		total += i + len(name)
	}
	for i := range fixed {
		total += i
	}
	for i := range &fixed {
		total += i
	}
	for i := range text {
		total += i
	}
	for i := range limit {
		total += i
	}
	return total
}

// commaOK is the idiom the Go spec names: a map index, a type assertion and
// a channel receive.
func commaOK(counts map[string]int, value any, updates chan int) bool {
	if _, ok := counts["x"]; !ok {
		return false
	}
	if _, ok := value.(string); !ok {
		return false
	}
	_, ok := <-updates
	return ok
}

// blanks never need a name, wherever they stand.
func blanks(names []string, _ int) {
	for _, name := range names {
		_ = name
	}
	var _ sync.Mutex
	_, _ = len(names), cap(names)
}

// typeParams are not names for values, so the rule leaves them alone.
func first[T any](items []T) (T, bool) {
	var empty T
	if len(items) == 0 {
		return empty, false
	}
	return items[0], true
}
