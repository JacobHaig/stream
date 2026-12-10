package violations

import "testing"

func TestAdd(t *testing.T) {
	h := &holder{} // want: h (short variable declaration)
	h.add(record{a: 1})
	if sum(h.data) != 1 {
		t.Fatal("sum")
	}
}

// A test file gets no other short names. tb is not on the list either: the
// list names three types, and testing.TB is not one of them.
func helper(tb testing.TB, n int) int { // want: tb (parameter); n (parameter)
	tb.Helper()
	return n
}
