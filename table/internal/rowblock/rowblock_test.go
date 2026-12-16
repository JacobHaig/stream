package rowblock_test

import (
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// roundTrip writes changes and reads them back.
func roundTrip(t *testing.T, changes zset.Batch[row.Row]) zset.Batch[row.Row] {
	t.Helper()
	var encoder rowblock.Encoder
	file, err := rowblock.AppendFile(nil, &encoder, changes)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var decoder rowblock.Decoder
	back, err := rowblock.DecodeFile(&decoder, file, nil)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(back) != len(changes) {
		t.Fatalf("read back %d changes, wrote %d", len(back), len(changes))
	}
	for index := range changes {
		if back[index] != changes[index] {
			t.Fatalf("change %d: read back %v weight %d, wrote %v weight %d",
				index, back[index].Row, back[index].Weight, changes[index].Row, changes[index].Weight)
		}
	}
	return back
}

func TestRoundTripKinds(t *testing.T) {
	builder := &row.Builder{}
	values := []row.Value{
		row.Null(), row.Bool(true), row.Bool(false),
		row.Int(0), row.Int(-1), row.Int(math.MinInt64), row.Int(math.MaxInt64),
		row.Float(0), row.Float(math.Inf(-1)), row.Float(math.NaN()), row.Float(-0.0), row.Float(1e308),
		row.String(""), row.String("hello"), row.String("\x00\xff not utf8"),
		row.Bytes(nil), row.Bytes([]byte{0, 1, 2}),
		row.TimestampMicros(math.MinInt64), row.TimestampMicros(0), row.Date(-19000), row.Date(0),
	}
	var changes zset.Batch[row.Row]
	for index, value := range values {
		builder.Reset()
		builder.Set(0, value)
		builder.Set(1, values[len(values)-1-index])
		builder.Set(2, row.Int(int64(index)))
		changes = append(changes, zset.Change[row.Row]{Row: builder.Row(), Weight: int64(index) - 10})
	}
	changes = slices.DeleteFunc(changes, func(change zset.Change[row.Row]) bool { return change.Weight == 0 })
	roundTrip(t, changes)
}

func TestRoundTripEmptyRows(t *testing.T) {
	var changes zset.Batch[row.Row]
	for index := range 10 {
		changes = append(changes, zset.Change[row.Row]{Row: row.Row{}, Weight: int64(index + 1)})
	}
	roundTrip(t, changes)
}

func TestRoundTripManyBlocks(t *testing.T) {
	changes := randomChanges(rand.New(rand.NewPCG(1, 2)), 3*rowblock.BlockChanges+7, 6)
	roundTrip(t, changes)
}

// TestBytesDoNotDependOnCores writes the same changes at several values
// of GOMAXPROCS and checks the bytes are the same (AGENTS rule 10).
func TestBytesDoNotDependOnCores(t *testing.T) {
	changes := randomChanges(rand.New(rand.NewPCG(3, 4)), 5000, 5)
	was := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(was)
	var first []byte
	for _, procs := range []int{1, 2, 3, 8} {
		runtime.GOMAXPROCS(procs)
		var encoder rowblock.Encoder
		file, err := rowblock.AppendFile(nil, &encoder, changes)
		if err != nil {
			t.Fatalf("GOMAXPROCS %d: %v", procs, err)
		}
		if first == nil {
			first = file
			continue
		}
		if !slices.Equal(first, file) {
			t.Fatalf("GOMAXPROCS %d gave %d bytes, GOMAXPROCS 1 gave %d", procs, len(file), len(first))
		}
	}
}

// TestEncoderReuse checks that a reused Encoder writes the same bytes as
// a fresh one: no state leaks from one block into the next.
func TestEncoderReuse(t *testing.T) {
	source := rand.New(rand.NewPCG(5, 6))
	batches := []zset.Batch[row.Row]{
		randomChanges(source, 100, 4), randomChanges(source, 2, 9), randomChanges(source, 4000, 3),
	}
	var shared rowblock.Encoder
	for _, batch := range batches {
		reused, err := rowblock.AppendFile(nil, &shared, batch)
		if err != nil {
			t.Fatal(err)
		}
		var fresh rowblock.Encoder
		alone, err := rowblock.AppendFile(nil, &fresh, batch)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(reused, alone) {
			t.Fatalf("a reused encoder wrote %d bytes, a fresh one %d", len(reused), len(alone))
		}
	}
}

func TestRejectsTruncatedFile(t *testing.T) {
	changes := randomChanges(rand.New(rand.NewPCG(7, 8)), 300, 4)
	var encoder rowblock.Encoder
	file, err := rowblock.AppendFile(nil, &encoder, changes)
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{1, 3, rowblock.HeaderLen, rowblock.HeaderLen + 1, len(file) / 2, len(file) - 1} {
		var decoder rowblock.Decoder
		if _, err := rowblock.DecodeFile(&decoder, file[:cut], nil); err == nil {
			t.Errorf("a file cut to %d of %d bytes decoded without an error", cut, len(file))
		}
	}
}

func TestRejectsJSONLines(t *testing.T) {
	var decoder rowblock.Decoder
	if _, err := rowblock.DecodeFile(&decoder, []byte(`{"w":1,"r":[1]}`+"\n"), nil); err == nil {
		t.Error("a JSON Lines file decoded as a block file")
	}
	if rowblock.IsBlockFile([]byte(`{"w":1`)) {
		t.Error("a JSON Lines file looks like a block file")
	}
}

// FuzzDecode checks that no input makes the decoder panic or read out of
// bounds, and that anything it accepts encodes back to itself.
func FuzzDecode(f *testing.F) {
	var encoder rowblock.Encoder
	for _, count := range []int{1, 3, 300} {
		file, err := rowblock.AppendFile(nil, &encoder, randomChanges(rand.New(rand.NewPCG(9, uint64(count))), count, 4))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(file)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoder rowblock.Decoder
		changes, err := rowblock.DecodeFile(&decoder, data, nil)
		if err != nil {
			return
		}
		var again rowblock.Encoder
		file, err := rowblock.AppendFile(nil, &again, changes)
		if err != nil {
			t.Fatalf("re-encoding %d accepted changes failed: %v", len(changes), err)
		}
		var third rowblock.Decoder
		back, err := rowblock.DecodeFile(&third, file, nil)
		if err != nil {
			t.Fatalf("decoding what we just wrote failed: %v", err)
		}
		if len(back) != len(changes) {
			t.Fatalf("round trip changed %d changes into %d", len(changes), len(back))
		}
		for index := range changes {
			if back[index] != changes[index] {
				t.Fatalf("change %d did not survive a round trip", index)
			}
		}
	})
}

// randomChanges makes count changes of up to width columns, with every
// kind, plenty of NULLs, repeated strings and some retractions.
func randomChanges(source *rand.Rand, count, width int) zset.Batch[row.Row] {
	words := []string{"alpha", "beta", "gamma", "delta", "", "a longer word than the others"}
	builder := &row.Builder{}
	out := make(zset.Batch[row.Row], 0, count)
	for range count {
		builder.Reset()
		for position := range width {
			switch source.IntN(9) {
			case 0:
				// leave it NULL
			case 1:
				builder.SetBool(position, source.IntN(2) == 0)
			case 2, 3:
				builder.SetInt(position, source.Int64N(1000)-500)
			case 4:
				builder.SetFloat(position, source.NormFloat64())
			case 5, 6:
				builder.SetString(position, words[source.IntN(len(words))])
			case 7:
				builder.Set(position, row.TimestampMicros(source.Int64N(1<<40)))
			case 8:
				builder.Set(position, row.Date(source.Int64N(20000)))
			}
		}
		weight := int64(1)
		if source.IntN(4) == 0 {
			weight = -1
		}
		out = append(out, zset.Change[row.Row]{Row: builder.Row(), Weight: weight})
	}
	return out
}
