package engine

import (
	"errors"
	"iter"
	"slices"
	"testing"
)

// readPieces takes every piece of the input as a recompute does, with the
// next one read ahead.
func readPieces(input iter.Seq2[any, error], ahead ...any) (pieces []any, err error) {
	next, stop := iter.Pull2(input)
	reader := &pieceReader{next: next, stop: stop, ahead: ahead}
	defer reader.close()
	for {
		piece, some, err := reader.take()
		if err != nil || !some {
			return pieces, err
		}
		pieces = append(pieces, piece)
		reader.readAhead()
		reader.readAhead() // reads no second one
	}
}

func TestPiecesReadAheadKeepTheirOrder(t *testing.T) {
	input := func(yield func(any, error) bool) {
		for piece := 2; piece < 50; piece++ {
			if !yield(piece, nil) {
				return
			}
		}
	}
	got, err := readPieces(input, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	var want []any
	for piece := range 50 {
		want = append(want, piece)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got pieces %v, want %v", got, want)
	}
}

func TestPiecesReadAheadGiveTheErrorInItsPlace(t *testing.T) {
	broken := errors.New("broken")
	got, err := readPieces(func(yield func(any, error) bool) {
		if yield(1, nil) {
			yield(nil, broken)
		}
	})
	if !errors.Is(err, broken) || !slices.Equal(got, []any{1}) {
		t.Fatalf("got pieces %v and error %v, want one piece and then %v", got, err, broken)
	}
}

// A failed round leaves a piece that nobody takes. The input must have
// stopped when close returns, as the epoch's staged files go next.
func TestCloseWaitsForThePieceReadAhead(t *testing.T) {
	stopped := false
	next, stop := iter.Pull2(func(yield func(any, error) bool) {
		defer func() { stopped = true }()
		for yield(1, nil) {
		}
	})
	reader := &pieceReader{next: next, stop: stop}
	if _, _, err := reader.take(); err != nil {
		t.Fatal(err)
	}
	reader.readAhead()
	reader.close()
	if !stopped {
		t.Fatal("the input still runs after close")
	}
}
