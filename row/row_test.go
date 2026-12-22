package row

import (
	"hash/maphash"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

func randValue(r *rand.Rand) Value {
	switch r.IntN(10) {
	case 0, 1:
		return Null()
	case 2:
		return Bool(r.IntN(2) == 1)
	case 3:
		// Mix small, boundary and large ints.
		switch r.IntN(4) {
		case 0:
			return Int(int64(r.IntN(300)) - 150)
		case 1:
			return Int([]int64{0, -1, 127, 128, -128, -129, math.MaxInt64, math.MinInt64, 1 << 31}[r.IntN(9)])
		default:
			return Int(int64(r.Uint64()) >> r.IntN(64))
		}
	case 4:
		return Float([]float64{0, math.Copysign(0, -1), 1.5, -2, math.NaN(), math.Inf(1), math.Inf(-1), r.NormFloat64() * 1e6}[r.IntN(8)])
	case 5, 6:
		const alphabet = "ab日本\x00\"\\"
		n := r.IntN(6)
		var b strings.Builder
		for range n {
			b.WriteString(string([]rune(alphabet)[r.IntN(7)]))
		}
		return String(b.String())
	case 7:
		b := make([]byte, r.IntN(4))
		for i := range b {
			b[i] = byte(r.IntN(256))
		}
		return Bytes(b)
	case 8:
		return TimestampMicros(int64(r.Uint64()) >> r.IntN(64))
	default:
		return Date(int64(r.IntN(40000)) - 20000)
	}
}

func randValues(r *rand.Rand, max int) []Value {
	vals := make([]Value, r.IntN(max+1))
	for i := range vals {
		vals[i] = randValue(r)
	}
	return vals
}

func trimmedLen(vals []Value) int {
	n := len(vals)
	for n > 0 && vals[n-1].IsNull() {
		n--
	}
	return n
}

func TestRowRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		vals := randValues(r, 12)
		row := Make(vals...)
		if got, want := row.Len(), trimmedLen(vals); got != want {
			t.Fatalf("Len = %d, want %d for %v", got, want, vals)
		}
		for i, v := range vals {
			if got := row.Get(i); got != v {
				t.Fatalf("Get(%d) = %#v, want %#v", i, got, v)
			}
		}
		if !row.Get(len(vals) + 3).IsNull() {
			t.Fatal("Get past the end is not NULL")
		}
		back, err := FromEncoding(row.Encoding())
		if err != nil || back != row {
			t.Fatalf("FromEncoding: %v", err)
		}
		n := 0
		for i, v := range row.All() {
			if v != vals[i] {
				t.Fatalf("All[%d] = %v, want %v", i, v, vals[i])
			}
			n++
		}
		if n != row.Len() {
			t.Fatalf("All yielded %d, want %d", n, row.Len())
		}
	}
}

func TestRowKinds(t *testing.T) {
	for _, stored := range []Row{
		{},
		Make(Int(1), Null(), Bool(true), Null()),
		Make(String(strings.Repeat("x", 256)), Date(-1)),
		Make(Null(), Bytes(make([]byte, 65536)), Float(2)),
	} {
		count := 0
		for index, kind := range stored.Kinds() {
			if index != count || kind != stored.Get(index).Kind() {
				t.Fatalf("position %d gave (%d, %v), want (%d, %v)", count, index, kind, count, stored.Get(count).Kind())
			}
			count++
		}
		if count != stored.Len() {
			t.Fatalf("got %d kinds, want %d", count, stored.Len())
		}
	}
}

func TestRowWideAndLong(t *testing.T) {
	// Force offset widths 2 and 4.
	var b Builder
	for i := range 300 {
		b.SetInt(i, int64(i))
	}
	row := b.Row()
	if row.Encoding()[0] != 2 || row.Len() != 300 || row.Get(299).Int() != 299 {
		t.Fatalf("wide row: w=%d len=%d", row.Encoding()[0], row.Len())
	}
	big := strings.Repeat("x", 70000)
	row = Make(String("a"), String(big), Int(7))
	if row.Encoding()[0] != 4 || row.Get(1).Str() != big || row.Get(2).Int() != 7 {
		t.Fatal("long row")
	}
	if _, err := FromEncoding(row.Encoding()); err != nil {
		t.Fatal(err)
	}
}

func TestRowEqualityMatchesValues(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	seed := maphash.MakeSeed()
	for range 20000 {
		a := randValues(r, 4)
		var b []Value
		if r.IntN(3) == 0 {
			b = append([]Value(nil), a...) // often equal
			if len(b) > 0 && r.IntN(2) == 0 {
				b[r.IntN(len(b))] = randValue(r)
			}
		} else {
			b = randValues(r, 4)
		}
		want := trimmedLen(a) == trimmedLen(b)
		for i := 0; want && i < trimmedLen(a); i++ {
			want = Equal(a[i], b[i])
		}
		ra, rb := Make(a...), Make(b...)
		if (ra == rb) != want {
			t.Fatalf("Make(%v) == Make(%v) is %v, want %v", a, b, ra == rb, want)
		}
		if want && ra.Hash(seed) != rb.Hash(seed) {
			t.Fatal("equal rows hash differently")
		}
	}
}

func TestTrailingNullInvariance(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for range 5000 {
		vals := randValues(r, 6)
		base := Make(vals...)
		padded := Make(append(vals, make([]Value, r.IntN(5))...)...)
		if base != padded {
			t.Fatalf("trailing nulls changed identity: %v", vals)
		}
		// Builder with a later SetNull past the end.
		var b Builder
		for i, v := range vals {
			b.Set(i, v)
		}
		b.SetNull(len(vals) + 2)
		if b.Row() != base {
			t.Fatal("builder SetNull past end changed identity")
		}
	}
	if Make() != (Row{}) || Make(Null(), Null()) != (Row{}) {
		t.Fatal("all-null row is not the zero Row")
	}
}

func TestFloatCanonical(t *testing.T) {
	if Float(math.Copysign(0, -1)) != Float(0) {
		t.Fatal("-0 != +0")
	}
	if Float(math.NaN()) != Float(math.Float64frombits(0x7FF0000000000123)) {
		t.Fatal("NaNs differ")
	}
	if Make(Float(math.NaN())) != Make(Float(-math.NaN())) {
		t.Fatal("NaN rows differ")
	}
	if Int(1) == Float(1) {
		t.Fatal("Int 1 == Float 1")
	}
}

func TestBuilderOrderAndReuse(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	var b Builder
	for range 5000 {
		vals := randValues(r, 10)
		// Set in random order, with some overwritten first.
		for _, i := range r.Perm(len(vals)) {
			if r.IntN(4) == 0 {
				b.Set(i, randValue(r))
			}
			b.Set(i, vals[i])
		}
		for i, v := range vals {
			if got := b.Get(i); got != v {
				t.Fatalf("Builder.Get(%d) = %v, want %v", i, got, v)
			}
		}
		if got, want := b.Row(), Make(vals...); got != want {
			t.Fatalf("builder row %v != %v", got, want)
		}
		if b.Len() != 0 {
			t.Fatal("Row did not reset")
		}
	}
}

func TestProjectKeyConcat(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	for range 10000 {
		vals := randValues(r, 8)
		row := Make(vals...)
		pos := make([]int, r.IntN(6))
		for i := range pos {
			pos[i] = r.IntN(10)
		}
		want := make([]Value, len(pos))
		for j, p := range pos {
			if p < len(vals) {
				want[j] = vals[p]
			}
		}
		if got := Project(row, pos); got != Make(want...) {
			t.Fatalf("Project(%v, %v) = %v, want %v", row, pos, got, want)
		}
		if Key(row, pos) != Project(row, pos) {
			t.Fatal("Key != Project")
		}
		anyNull := false
		for _, v := range want {
			anyNull = anyNull || v.IsNull()
		}
		if AnyNull(row, pos) != anyNull {
			t.Fatalf("AnyNull(%v, %v) wrong", row, pos)
		}

		other := randValues(r, 5)
		width := len(vals) + r.IntN(3)
		all := append(append(append([]Value(nil), vals...), make([]Value, width-len(vals))...), other...)
		if got := Concat(row, width, Make(other...)); got != Make(all...) {
			t.Fatalf("Concat = %v, want %v", got, Make(all...))
		}
	}
	row := Make(Int(1), String("x"))
	if Project(row, []int{0, 1, 2}).Encoding() != row.Encoding() {
		t.Fatal("identity projection changed the row")
	}
}

func TestCompare(t *testing.T) {
	ts := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	ordered := []Value{
		Null(), Bool(false), Bool(true), Float(math.Inf(-1)), Int(math.MinInt64), Int(-1), Float(-0.5),
		Int(0), Float(0.5), Int(1), Float(1.5), Int(1 << 53), Float(1<<53 + 2), Int(math.MaxInt64),
		Float(math.Inf(1)), Float(math.NaN()), String(""), String("a"), String("b"), Bytes([]byte{0}),
		Date(0), TimestampMicros(1), DateOf(ts), Timestamp(ts.Add(time.Microsecond)),
	}
	for i, a := range ordered {
		for j, b := range ordered {
			want := cmpI(int64(i), int64(j))
			if got := Compare(a, b); got != want {
				t.Errorf("Compare(%v %v, %v %v) = %d, want %d", a.Kind(), a, b.Kind(), b, got, want)
			}
		}
	}
	if Compare(Int(1), Float(1)) != 0 || Compare(Date(1), TimestampMicros(microsPerDay)) != 0 {
		t.Error("numeric or date equality across kinds")
	}
	// Exactness at the int64 edge: 2^63-1 < 2^63 (as float).
	if Compare(Int(math.MaxInt64), Float(0x1p63)) != -1 {
		t.Error("MaxInt64 vs 2^63")
	}
	if Compare(Int(1<<53+1), Float(1<<53)) != 1 {
		t.Error("2^53+1 vs float 2^53")
	}
}

func TestCompareProperties(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	for range 50000 {
		a, b, c := randValue(r), randValue(r), randValue(r)
		if Compare(a, b) != -Compare(b, a) {
			t.Fatalf("antisymmetry: %v %v", a, b)
		}
		if Compare(a, b) <= 0 && Compare(b, c) <= 0 && Compare(a, c) > 0 {
			t.Fatalf("transitivity: %v %v %v", a, b, c)
		}
		if a == b && Compare(a, b) != 0 {
			t.Fatalf("equal values compare non-zero: %v", a)
		}
	}
}

func TestValueText(t *testing.T) {
	ts := time.Date(2026, 12, 7, 10, 30, 0, 123456000, time.UTC)
	cases := []struct {
		v          Value
		text, json string
	}{
		{Null(), "NULL", "null"},
		{Bool(true), "true", "true"},
		{Int(-42), "-42", "-42"},
		{Float(1), "1.0", "1"},
		{Float(2.5), "2.5", "2.5"},
		{Float(1e21), "1e+21", "1e+21"},
		{Float(math.NaN()), "NaN", `"NaN"`},
		{String("a\"b"), "a\"b", `"a\"b"`},
		{Bytes([]byte{0xAB, 1}), "0xab01", `"qwE="`},
		{Timestamp(ts), "2026-12-07T10:30:00.123456Z", `"2026-12-07T10:30:00.123456Z"`},
		{DateOf(ts), "2026-12-07", `"2026-12-07"`},
	}
	for _, c := range cases {
		if got := c.v.String(); got != c.text {
			t.Errorf("String(%#v) = %q, want %q", c.v, got, c.text)
		}
		if got := string(c.v.AppendJSON(nil)); got != c.json {
			t.Errorf("AppendJSON(%#v) = %q, want %q", c.v, got, c.json)
		}
	}
	if got := Make(Int(1), Null(), String("x")).String(); got != "(1, NULL, x)" {
		t.Errorf("Row.String = %q", got)
	}
	if v, err := ParseTimestamp("2026-12-07 10:30:00.123456"); err != nil || v != Timestamp(ts) {
		t.Errorf("ParseTimestamp = %v, %v", v, err)
	}
	if v, err := ParseDate("1969-12-31"); err != nil || v.Days() != -1 {
		t.Errorf("ParseDate = %v, %v", v, err)
	}
	if Date(-1).Time() != time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC) {
		t.Error("Date.Time")
	}
}

func TestAccessorPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Int() on a String did not panic")
		}
	}()
	_ = String("x").Int()
}

func TestFromEncodingRejects(t *testing.T) {
	bad := []string{
		"\x03\x01\x02\x00",          // width 3
		"\x01\x00",                  // zero columns
		"\x01\x01\x00\x00",          // trailing null
		"\x01\x01\x02\x02\x01\x00",  // non-minimal int 1 in 2 bytes
		"\x01\x01\x01\x01\x02",      // bool 2
		"\x02\x01\x00\x04\x01\x00a", // width not minimal
		"\x01\x01\x04\x02a",         // short payload
		"\x01\x01\x09\x00",          // unknown kind
	}
	for _, s := range bad {
		if _, err := FromEncoding(s); err == nil {
			t.Errorf("FromEncoding(%q) accepted", s)
		}
	}
}

func FuzzFromEncoding(f *testing.F) {
	f.Add("")
	f.Add(Make(Int(1), String("abc"), Null(), Float(2.5)).Encoding())
	f.Add(Make(Bool(true), Bytes([]byte{1, 2}), Date(-3), TimestampMicros(1<<40)).Encoding())
	f.Add(Make(Decimal(0, 1250, 2), Decimal(-1, 0, 0), Decimal(0, 1<<63, 38)).Encoding())
	f.Add(Make(Array(Int(1), Null()), Struct(Field{"a", String("x")}), Map([]Value{String("k")}, []Value{Array()})).Encoding())
	f.Fuzz(func(t *testing.T, s string) {
		r, err := FromEncoding(s)
		if err != nil {
			return
		}
		// A valid encoding must decode and re-encode to itself.
		var vals []Value
		for _, v := range r.All() {
			vals = append(vals, v)
		}
		if again := Make(vals...); again != r {
			t.Fatalf("re-encoding differs: %q vs %q", again.Encoding(), s)
		}
		_ = r.String()
		_ = Project(r, []int{2, 0})
	})
}

var sink Row
var sinkV Value

func benchRow() Row {
	return Make(Int(12345), String("user_000123"), Float(19.99), Bool(true), String("2026-12-07"),
		Int(42), String("click"), Null(), String("https://example.com/a/b"), Int(1733500000))
}

func BenchmarkGet(b *testing.B) {
	r := benchRow()
	for i := 0; b.Loop(); i++ {
		sinkV = r.Get(i % 10)
	}
}

func BenchmarkBuilder(b *testing.B) {
	var bl Builder
	b.ReportAllocs()
	for b.Loop() {
		bl.SetInt(0, 12345)
		bl.SetString(1, "user_000123")
		bl.SetFloat(2, 19.99)
		bl.SetBool(3, true)
		bl.SetString(4, "2026-12-07")
		bl.SetInt(5, 42)
		bl.SetString(6, "click")
		bl.SetString(8, "https://example.com/a/b")
		bl.SetInt(9, 1733500000)
		sink = bl.Row()
	}
}

func BenchmarkProject(b *testing.B) {
	r := benchRow()
	pos := []int{1, 0, 6, 2}
	b.ReportAllocs()
	for b.Loop() {
		sink = Project(r, pos)
	}
}

func BenchmarkKey(b *testing.B) {
	r := benchRow()
	pos := []int{1}
	b.ReportAllocs()
	for b.Loop() {
		sink = Key(r, pos)
	}
}

func BenchmarkConcat(b *testing.B) {
	r := benchRow()
	b.ReportAllocs()
	for b.Loop() {
		sink = Concat(r, 10, r)
	}
}

func BenchmarkRowMapLookup(b *testing.B) {
	m := map[Row]int64{}
	rows := make([]Row, 1000)
	for i := range rows {
		rows[i] = Make(Int(int64(i)), String("user"), Float(1.5))
		m[rows[i]] = 1
	}
	for i := 0; b.Loop(); i++ {
		m[rows[i%1000]]++
	}
}
