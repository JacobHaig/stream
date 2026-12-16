package table

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	mrand "math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// randomValue returns a value of a random kind, often one that is hard
// to encode: extremes, NaN, invalid UTF-8, NUL bytes.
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

// randomFile returns a data file of n changes with random rows of up to
// five values, random non-zero weights and an occasional long row, so
// that a block can be longer than a piece of the reader.
func randomFile(rng *mrand.Rand, n int) []byte {
	changes := make(zset.Batch[row.Row], 0, n)
	for range n {
		vals := make([]row.Value, rng.IntN(6))
		for j := range vals {
			vals[j] = randomValue(rng)
		}
		if rng.IntN(200) == 0 {
			vals = append(vals, row.String(strings.Repeat("long ", 400)))
		}
		weight := int64(rng.IntN(4) + 1)
		if rng.IntN(3) == 0 {
			weight = -weight
		}
		changes = append(changes, zset.Change[row.Row]{Row: row.Make(vals...), Weight: weight})
	}
	return blockFile(changes)
}

// blockFile encodes changes as a whole data file.
func blockFile(changes zset.Batch[row.Row]) []byte {
	var encoder rowblock.Encoder
	data, err := rowblock.AppendFile(nil, &encoder, changes)
	if err != nil {
		panic(err)
	}
	return data
}

// intFile is a data file of count changes, each one integer.
func intFile(count int) []byte {
	changes := make(zset.Batch[row.Row], count)
	for i := range changes {
		changes[i] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(i))), Weight: 1}
	}
	return blockFile(changes)
}

// serialChanges is what the block format's own decoder reads from data.
func serialChanges(t *testing.T, data []byte) zset.Batch[row.Row] {
	t.Helper()
	var decoder rowblock.Decoder
	out, err := rowblock.DecodeFile(&decoder, data, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// blockChanges reads data with eachRowBlock.
func blockChanges(data []byte) (zset.Batch[row.Row], error) {
	var out zset.Batch[row.Row]
	err := eachRowBlock(context.Background(), bytes.NewReader(data), func(b zset.Batch[row.Row]) error {
		out = append(out, b...)
		return nil
	})
	return out, err
}

func equalChanges(t *testing.T, got, want zset.Batch[row.Row]) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d changes, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("change %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

// eachRowBlock gives the changes the block decoder gives, in the same
// order, with one goroutine or several, whatever the piece size.
func TestEachRowBlockMatchesDecoder(t *testing.T) {
	defer func(n int) { rowBlockSize = n }(rowBlockSize)
	rng := mrand.New(mrand.NewPCG(3, 4))
	data := randomFile(rng, 3*rowblock.BlockChanges+500)
	want := serialChanges(t, data)
	for _, procs := range []int{1, 4} {
		prev := runtime.GOMAXPROCS(procs)
		for _, size := range []int{1, 7, 100, 4096, 1 << 20} {
			rowBlockSize = size
			got, err := blockChanges(data)
			if err != nil {
				t.Fatalf("procs %d, piece %d: %v", procs, size, err)
			}
			equalChanges(t, got, want)
		}
		runtime.GOMAXPROCS(prev)
	}
}

// Anything but a whole block file fails the read, and is never decoded
// some other way: the JSON Lines of older builds, an empty file, a file
// cut inside its header or inside a block, and a block that is garbage.
func TestEachRowBlockRefusesWhatIsNotABlockFile(t *testing.T) {
	defer func(n int) { rowBlockSize = n }(rowBlockSize)
	whole := intFile(2*rowblock.BlockChanges + 10)
	garbage := bytes.Clone(whole)
	garbage[rowblock.HeaderLen+3] ^= 0xff
	files := map[string][]byte{
		"json lines":   []byte("{\"w\":1,\"r\":[1]}\n"),
		"empty":        nil,
		"short header": whole[:3],
		"mid-block":    whole[:len(whole)-3],
		"garbage":      garbage,
	}
	for name, data := range files {
		for _, size := range []int{64, 1 << 20} {
			rowBlockSize = size
			if got, err := blockChanges(data); err == nil {
				t.Fatalf("%s, piece %d: read %d changes and no error", name, size, len(got))
			}
		}
	}
}

// errAfter returns its data, then err.
type errAfter struct {
	r   io.Reader
	err error
}

func (e *errAfter) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if errors.Is(err, io.EOF) {
		return n, e.err
	}
	return n, err
}

// A read error after the first block fails the read; a callback that
// stops ends it early. Neither leaves a goroutine behind.
func TestEachRowBlockStops(t *testing.T) {
	defer func(n int) { rowBlockSize = n }(rowBlockSize)
	rowBlockSize = 512
	data := intFile(3 * rowblock.BlockChanges)

	boom := errors.New("boom")
	err := eachRowBlock(context.Background(), &errAfter{r: bytes.NewReader(data), err: boom}, func(zset.Batch[row.Row]) error { return nil })
	if !errors.Is(err, boom) {
		t.Fatalf("read error: got %v, want boom", err)
	}

	stop := errors.New("stop")
	calls := 0
	err = eachRowBlock(context.Background(), bytes.NewReader(data), func(zset.Batch[row.Row]) error {
		calls++
		if calls == 3 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || calls != 3 {
		t.Fatalf("stop: got %v after %d calls, want stop after 3", err, calls)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eachRowBlock(ctx, bytes.NewReader(data), func(zset.Batch[row.Row]) error { return nil }); !errors.Is(err, context.Canceled) && err != nil {
		t.Fatalf("cancelled: got %v", err)
	}

	if left := waitForBlockGoroutines(); left > 0 {
		t.Fatalf("%d goroutine of eachRowBlock is still running", left)
	}
}

// blockGoroutines counts the goroutines that are inside eachRowBlock: its
// reader and its decoders, which all run in closures of that function.
// Counting them by name, rather than counting every goroutine of the
// process, keeps the check about this code: a finalizer or a goroutine
// another package starts does not change the number.
func blockGoroutines() int {
	stacks := make([]byte, 1<<16)
	for {
		// A dump that filled the buffer may have been cut short, and a
		// goroutine cut off is one this would not count.
		if size := runtime.Stack(stacks, true); size < len(stacks) {
			stacks = stacks[:size]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	return bytes.Count(stacks, []byte("table.eachRowBlock.func"))
}

// waitForBlockGoroutines returns how many goroutines of eachRowBlock are
// left once they have had a moment to go. eachRowBlock waits for its own
// goroutines before it returns, so the count is normally zero at once; a
// goroutine that has returned can still be in the stacks for an instant,
// and one that leaked stays there for the whole second.
func waitForBlockGoroutines() int {
	left := 0
	for range 100 {
		if left = blockGoroutines(); left == 0 {
			return 0
		}
		time.Sleep(10 * time.Millisecond)
	}
	return left
}
