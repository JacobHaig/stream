package row

import (
	"bytes"
	"encoding/gob"
	"math"
	"testing"
	"time"
)

func gobRoundTrip[T any](t *testing.T, in T) T {
	t.Helper()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&in); err != nil {
		t.Fatalf("encode %v: %v", in, err)
	}
	var out T
	if err := gob.NewDecoder(&buf).Decode(&out); err != nil {
		t.Fatalf("decode %v: %v", in, err)
	}
	return out
}

func gobValues() []Value {
	ts := time.Date(2026, 12, 7, 1, 2, 3, 456000, time.UTC)
	return []Value{
		Null(), Bool(true), Bool(false), Int(0), Int(-1), Int(math.MaxInt64), Int(math.MinInt64),
		Float(0), Float(math.Copysign(0, -1)), Float(1.5), Float(math.NaN()), Float(math.Inf(-1)),
		String(""), String("héllo"), Bytes(nil), Bytes([]byte{0, 1, 255}),
		Timestamp(ts), TimestampMicros(-1), Date(0), DateOf(ts),
	}
}

func TestGobValue(t *testing.T) {
	for _, v := range gobValues() {
		if got := gobRoundTrip(t, v); got != v {
			t.Errorf("%v (%s) round-trips to %v (%s)", v, v.Kind(), got, got.Kind())
		}
	}
}

func TestGobRow(t *testing.T) {
	vals := gobValues()
	rows := []Row{{}, Make(Null()), Make(Int(1)), Make(vals...), Make(String(""), Null(), Int(3))}
	for _, r := range rows {
		if got := gobRoundTrip(t, r); got != r {
			t.Errorf("%v round-trips to %v", r, got)
		}
	}
	// Rows as map keys and in slices, as operator state holds them.
	m := map[Row][]Value{Make(Int(1)): {Int(2), Null()}, {}: {String("")}}
	got := gobRoundTrip(t, m)
	if len(got) != 2 || got[Make(Int(1))][0] != Int(2) || got[Make(Int(1))][1] != Null() || got[Row{}][0] != String("") {
		t.Errorf("map round-trips to %v", got)
	}
}

func TestGobDecodeRejectsBadInput(t *testing.T) {
	var r Row
	if err := r.GobDecode([]byte{9, 9}); err == nil {
		t.Error("Row.GobDecode accepted a bad encoding")
	}
	var v Value
	if err := v.GobDecode([]byte(Make(Int(1), Int(2)).Encoding())); err == nil {
		t.Error("Value.GobDecode accepted two values")
	}
}
