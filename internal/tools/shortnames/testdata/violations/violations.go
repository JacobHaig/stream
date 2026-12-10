// Package violations holds one example of every declaration the check
// rejects. Each line that should be reported carries a "want:" comment with
// the name and the kind the report must print for it.
package violations

import "testing"

// The three testing parameters are allowed in _test.go files and nowhere
// else, so this one is reported.
func helpOutsideATest(t *testing.T) { // want: t (parameter)
	t.Helper()
}

var p = 1 // want: p (package-level var)

const q = 2 // want: q (package-level const)

type record struct {
	a    int // want: a (struct field)
	Name string
}

type holder struct {
	data []record
	mu   int // want: mu (struct field)
}

func (h *holder) add(r record) { // want: h (method receiver); r (parameter)
	h.data = append(h.data, r)
}

func sum(rows []record) (n int) { // want: n (named result)
	for _, r := range rows { // want: r (range value)
		n += r.a
	}
	return n
}

func keys(byName map[string]int) int {
	total := 0
	for k := range byName { // want: k (range key)
		total += len(k)
	}
	for k, v := range byName { // want: k (range key); v (range value)
		total += len(k) + v
	}
	return total
}

func locals(rows []record) int {
	var x int          // want: x (var)
	const z = 3        // want: z (const)
	y := len(rows) + z // want: y (short variable declaration)
	x = y
	return x
}

// found is "ok" outside the comma-ok idiom: a function that returns a bool
// says something of its own, so the name has to say it too.
func found(rows []record) int {
	v, ok := lookup(rows) // want: v (short variable declaration); ok (short variable declaration)
	if !ok {
		return 0
	}
	return v
}

func lookup(rows []record) (int, bool) {
	if len(rows) == 0 {
		return 0, false
	}
	return rows[0].a, true
}

// channels and iterators have no index, so the one name a range over them
// declares is a value and needs a real one.
func drain(updates chan int) int {
	total := 0
	for u := range updates { // want: u (range key)
		total += u
	}
	return total
}

// shadow is a parameter list where every name is too short.
func shadow(a, b int, c string) int { // want: a (parameter); b (parameter); c (parameter)
	return a + b + len(c)
}
