package table

import (
	"bytes"
	"context"
	"errors"
	"io"
	mrand "math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// randomFile returns n change lines with random rows, some blank lines,
// some lines in a form only the slow path reads, some zero weights and an
// occasional long line.
func randomFile(rng *mrand.Rand, n int) []byte {
	var out []byte
	for i := range n {
		vals := make([]row.Value, rng.IntN(6))
		for j := range vals {
			vals[j] = randomValue(rng)
		}
		if rng.IntN(200) == 0 {
			vals = append(vals, row.String(strings.Repeat("long ", 400)))
		}
		w := int64(rng.IntN(5) - 1)
		switch {
		case i%97 == 0:
			out = append(out, "\n  \n"...)
		case i%89 == 0:
			out = append(out, ` { "w" : 1 , "r" : [ 7 ] }`+"\n"...)
			continue
		}
		out = appendRowLine(out, w, row.Make(vals...))
	}
	return out
}

// serialChanges is what a rowDecoder reads from data: the changes of
// non-zero weight.
func serialChanges(t *testing.T, data []byte) zset.Batch[row.Row] {
	t.Helper()
	rows, ws := decodeAllLines(t, data)
	var out zset.Batch[row.Row]
	for i, r := range rows {
		if ws[i] != 0 {
			out = append(out, zset.Change[row.Row]{Row: r, Weight: ws[i]})
		}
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

// eachRowBlock gives the changes a rowDecoder gives, in the same order,
// with one goroutine or several, whatever the block size, with or without
// a newline at the end of the file.
func TestEachRowBlockMatchesDecoder(t *testing.T) {
	defer func(n int) { rowBlockSize = n }(rowBlockSize)
	rng := mrand.New(mrand.NewPCG(3, 4))
	data := randomFile(rng, 5000)
	want := serialChanges(t, data)
	for _, procs := range []int{1, 4} {
		prev := runtime.GOMAXPROCS(procs)
		for _, size := range []int{1, 7, 100, 4096, 1 << 20} {
			rowBlockSize = size
			for _, d := range [][]byte{data, bytes.TrimSuffix(data, []byte("\n")), nil} {
				got, err := blockChanges(d)
				if err != nil {
					t.Fatalf("procs %d, block %d: %v", procs, size, err)
				}
				w := want
				if d == nil {
					w = nil
				}
				equalChanges(t, got, w)
			}
		}
		runtime.GOMAXPROCS(prev)
	}
}

// A bad line fails the read with its line number in the file, from any
// block.
func TestEachRowBlockErrorLine(t *testing.T) {
	defer func(n int) { rowBlockSize = n }(rowBlockSize)
	var data []byte
	for i := range 1000 {
		if i == 876 {
			data = append(data, "not json\n"...)
			continue
		}
		data = appendRowLine(data, 1, row.Make(row.Int(int64(i))))
	}
	for _, size := range []int{64, 1 << 20} {
		rowBlockSize = size
		_, err := blockChanges(data)
		if err == nil || !strings.Contains(err.Error(), "change 877:") {
			t.Fatalf("block %d: got %v, want an error at change 877", size, err)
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
	var data []byte
	for i := range 2000 {
		data = appendRowLine(data, 1, row.Make(row.Int(int64(i))))
	}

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
