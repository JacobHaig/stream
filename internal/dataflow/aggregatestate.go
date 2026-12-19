package dataflow

import (
	"errors"
	"fmt"
	"io"
)

// The saved state of an aggregate node is its groups, written with
// encoding/gob. Gob matches fields by name and passes over those it does not
// know, so a change to an accumulator would load old state as something
// else, or as nothing, and say nothing. An aggregate whose accumulator has
// changed therefore puts a mark before the gob stream: aggregateMagic and
// the version of its accumulator (Agg.Format). Like the other marks in
// state.go, it is a byte no gob stream starts with.
//
// State without the mark, or with another version, is refused with
// ErrStateFormat, and the engine asks for a full refresh. A rounded total
// cannot be turned into an exact one: what was lost is only in the sources.
//
// An aggregate without a Format has no mark. That is every one that keeps
// no sum, and those the user defines.
const aggregateMagic = 0xB4

// ExactSums is the Format of the aggregates that keep an IntegerSum or a
// FloatSum. Raise it when the saved form of either changes.
const ExactSums = 1

// DecimalSums is the Format of the aggregates that also keep a DecimalSum.
// A binary that does not know it refuses the state; gob alone would load
// the sums as zero.
const DecimalSums = 2

// writeFormat starts the state of an aggregate node.
func writeFormat(dst io.Writer, format byte) error {
	if format == 0 {
		return nil
	}
	if _, err := dst.Write([]byte{aggregateMagic, format}); err != nil {
		return fmt.Errorf("dataflow: encode state: %w", err)
	}
	return nil
}

// readFormat reads what writeFormat wrote and leaves src at the groups.
func readFormat(src io.Reader, format byte) error {
	if format == 0 {
		return nil // decodeState refuses a mark
	}
	var mark [2]byte
	if _, err := io.ReadFull(src, mark[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: truncated aggregate", errState)
		}
		return fmt.Errorf("dataflow: read state: %w", err)
	}
	if mark[0] != aggregateMagic {
		return fmt.Errorf("%w: the sums of this aggregate were saved before they were exact", ErrStateFormat)
	}
	if mark[1] != format {
		return fmt.Errorf("%w: aggregate version %d, want %d", ErrStateFormat, mark[1], format)
	}
	return nil
}
