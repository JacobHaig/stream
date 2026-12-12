package table

import (
	"bytes"
	"math"
	mrand "math/rand/v2"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func randomValue(rng *mrand.Rand) row.Value {
	switch rng.IntN(12) {
	case 0:
		return row.Null()
	case 1:
		return row.Bool(rng.IntN(2) == 0)
	case 2:
		return row.Int(rng.Int64() - math.MaxInt64/2)
	case 3:
		return row.Int([]int64{0, -1, math.MinInt64, math.MaxInt64}[rng.IntN(4)])
	case 4:
		return row.Float(rng.NormFloat64() * math.Pow(10, float64(rng.IntN(40)-20)))
	case 5:
		return row.Float([]float64{0, 3, -2.5, math.NaN(), math.Inf(1), math.Inf(-1), 1e21, 5e-324}[rng.IntN(8)])
	case 6:
		return row.String([]string{"", "plain", "quote \" and \\ and /", "tab\tnew\nline", "héllo ✓  ", "<&>", "\x00\x01"}[rng.IntN(7)])
	case 7:
		return row.String(string([]byte{0xff, byte(rng.IntN(256))}))
	case 8:
		b := make([]byte, rng.IntN(5))
		for i := range b {
			b[i] = byte(rng.IntN(256))
		}
		return row.Bytes(b)
	case 9:
		return row.TimestampMicros(rng.Int64N(1<<50) - 1<<49)
	case 10:
		return row.Date(rng.Int64N(100000) - 50000)
	}
	return row.String(strings.Repeat("x", rng.IntN(50)))
}

// decodeAllLines reads a version 1 data file through the reader the
// table really uses, in pieces, so that a line longer than a piece goes
// through the buffer growth too. Changes of weight 0 are not returned:
// the reader drops them.
func decodeAllLines(t *testing.T, data []byte) ([]row.Row, []int64) {
	t.Helper()
	var rows []row.Row
	var ws []int64
	err := eachRowBlock(t.Context(), bytes.NewReader(data), func(batch zset.Batch[row.Row]) error {
		for _, change := range batch {
			rows, ws = append(rows, change.Row), append(ws, change.Weight)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows, ws
}

// Every row written by appendRowLine decodes to the identical row.
func TestRowDecoderRoundTrip(t *testing.T) {
	rng := mrand.New(mrand.NewPCG(7, 8))
	var want []row.Row
	var weights []int64
	var data []byte
	for range 5000 {
		var b row.Builder
		for i := range rng.IntN(12) {
			b.Set(i, randomValue(rng))
		}
		r := b.Row()
		w := rng.Int64N(7) - 3
		data = appendRowLine(data, w, r)
		if w == 0 {
			continue // the reader drops these; see decodeAllLines
		}
		want, weights = append(want, r), append(weights, w)
	}
	got, ws := decodeAllLines(t, data)
	if len(got) != len(want) {
		t.Fatalf("decoded %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] || ws[i] != weights[i] {
			t.Fatalf("row %d: got %v w %d, want %v w %d", i, got[i], ws[i], want[i], weights[i])
		}
		// The slow path agrees.
		d := &rowDecoder{}
		line := bytes.TrimSpace(appendRowLine(nil, weights[i], want[i]))
		if r, w, err := d.slow(line); err != nil || r != want[i] || w != weights[i] {
			t.Fatalf("slow path row %d: %v %d %v", i, r, w, err)
		}
	}
}

// Lines in other JSON forms, long lines, blank lines, CRLF and a missing
// final newline all decode.
func TestRowDecoderOtherForms(t *testing.T) {
	// A line several times longer than a read piece, so the reader has
	// to grow its buffer around it.
	long := strings.Repeat("y", 3*rowBlockSize)
	input := "\n" +
		`{ "w" : 2, "r" : [ 1, "a", {"t": 5} ] }` + "\r\n" +
		`{"r":[true],"w":-1}` + "\n" +
		`{"w":1,"r":["` + long + `"]}` + "\n" +
		`{"w":1,"r":[]}` + "\n" +
		`{"w":3,"r":[null,1.5e3,{"d":-2}]}`
	got, ws := decodeAllLines(t, []byte(input))
	want := []row.Row{
		row.Make(row.Int(1), row.String("a"), row.TimestampMicros(5)),
		row.Make(row.Bool(true)),
		row.Make(row.String(long)),
		row.Make(),
		row.Make(row.Null(), row.Float(1500), row.Date(-2)),
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows: %v", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %v, want %v", i, got[i], want[i])
		}
	}
	if ws[0] != 2 || ws[1] != -1 || ws[4] != 3 {
		t.Errorf("weights = %v", ws)
	}
	for _, bad := range []string{`{"w":1,"r":[1,]}`, `{"w":1,"r":[01x]}`, `{"w":1,"r":[{"q":1}]}`, `not json`, `{"w":99999999999999999999,"r":[]}`} {
		d := &rowDecoder{}
		if _, err := d.decodeLines([]byte(bad), 0, nil); err == nil {
			t.Errorf("%s: err = %v, want a decode error", bad, err)
		}
	}
}
