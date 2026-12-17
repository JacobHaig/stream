// Package nodemem is the memory bound of one node: how many bytes of source
// data a pipeline on this node may hold at once.
//
// A file source asks the bound whether a source fits before it reads it
// whole, and reads it in chunks when it does not. A scheduler asks the same
// question about a node before it places work there. Both get their answer
// from a Bound, which carries the number together with a record of where the
// number came from, so a report can explain it.
//
// # Where the number comes from
//
// Detect works the bound out once, in this order:
//
//  1. GOMEMLIMIT, when it is set. It is a ceiling the Go runtime enforces on
//     the whole heap, and whoever set it was saying what this process may
//     use, so it beats anything this package could work out for itself.
//  2. The machine's physical memory.
//  3. The built-in fallback, on a system this package cannot ask.
//
// # Why a share, and why these shares
//
// Raw source bytes are the smallest part of what a running pipeline holds.
// The rows decoded from them take two to four times their encoded size,
// because text becomes values, strings and maps. On top of that the engine
// holds operator state (join indexes, aggregate state, CDC keys) and the
// output of the epoch it is about to commit.
//
// So the bound takes a quarter of GOMEMLIMIT. That leaves three quarters for
// the decoded rows, the state and the output, under a ceiling that belongs
// to this process alone.
//
// The share of the machine's memory is half of that, an eighth, for two
// reasons. The machine is not ours: the system, its page cache and every
// other process want some of it. And GOMEMLIMIT being unset means the
// collector is pacing on GOGC alone, where the heap grows to about twice the
// live set before a cycle runs, so everything the pipeline holds is paid for
// twice.
//
// # The floor
//
// A bound below 64 MiB makes a reader cut ordinary files into many pieces,
// and the cost per piece (opening the file again, reading its header again,
// another epoch) soon beats the memory it saves. So 64 MiB is the floor
// under every origin, and it is the fallback as well.
//
// On a node small enough for the floor to bite, the bound is a larger share
// of memory than the shares above ask for. A node that small was not going
// to run a pipeline comfortably either way, and the floor at least lets it
// make progress.
//
// # No cap
//
// There is no cap at the top. Everything the share holds memory back for
// grows with the machine, so the ratio holds at every size, and a cap would
// be a guess about what else the node is doing. A node with other work on it
// says so with Of. The one thing that would earn a cap is a reader that
// cannot handle a buffer above some size; that limit belongs to the reader,
// and gets written down here when one appears.
package nodemem

import (
	"math"
	"runtime/debug"
	"strconv"
	"sync"
)

// How much of what the node has may be held as raw source bytes: one part in
// goMemLimitParts of GOMEMLIMIT, or one part in systemParts of the machine's
// memory. The package comment says why these two differ.
const (
	goMemLimitParts = 4
	systemParts     = 8
)

// floorBytes is the smallest bound a node is given, and the bound it is
// given when nothing about its memory is known.
const floorBytes = 64 << 20

// An Origin says how a bound was decided, so that a report can explain the
// number. Its String reads as the thing a bound came "from".
type Origin uint8

// The ways a bound is decided.
const (
	OriginDefault    Origin = iota // nothing was known; the built-in fallback
	OriginSet                      // a person or a config set it
	OriginGoMemLimit               // a share of GOMEMLIMIT
	OriginSystem                   // a share of the machine's memory
	OriginShare                    // a share of the engine's memory limit
)

// String names the origin as the source a number came from, so that it reads
// after the word "from".
func (origin Origin) String() string {
	switch origin {
	case OriginDefault:
		return "the built-in default"
	case OriginSet:
		return "a setting"
	case OriginGoMemLimit:
		return "GOMEMLIMIT"
	case OriginSystem:
		return "the machine's memory"
	case OriginShare:
		return "the engine's memory limit"
	}
	return "an unknown source"
}

// A Bound is how many bytes of source data a pipeline on one node may hold
// at once, and where that number came from. It is a plain value: copy it,
// compare it, hand it to a scheduler.
//
// Get one from Detect or Of. The zero Bound holds nothing and fits nothing,
// so it is not a bound to run under.
type Bound struct {
	// Bytes is the bound itself. In every Bound this package returns it is
	// positive.
	Bytes int64
	// From says how Bytes was decided.
	From Origin
}

// Of returns an explicit bound of that many bytes, from OriginSet.
//
// A number of bytes below one is not a bound: a reader held to it could
// never read anything and would make no progress at all. So a number below
// one is replaced by the fallback, the same one Detect uses when it knows
// nothing. Any positive number is kept exactly as it is, small or large,
// because an explicit bound is the caller's own statement about the node.
func Of(bytes int64) Bound {
	if bytes < 1 {
		bytes = floorBytes
	}
	return Bound{Bytes: bytes, From: OriginSet}
}

// detected holds the answer Detect gives, worked out on the first call.
var detected = sync.OnceValue(detect)

// Detect returns the bound for this machine. It works the bound out on the
// first call and gives the same answer to every later one, so it is cheap to
// call as often as a reader likes. It never fails: a system call that does
// not answer leaves the fallback standing.
func Detect() Bound { return detected() }

// detect works out the bound. Detect memoises it; the tests call this.
func detect() Bound {
	if limit := debug.SetMemoryLimit(-1); limit > 0 && limit < math.MaxInt64 {
		return shareOf(limit, goMemLimitParts, OriginGoMemLimit)
	}
	if total, known := Total(); known && total > 0 {
		return shareOf(total, systemParts, OriginSystem)
	}
	return Bound{Bytes: floorBytes, From: OriginDefault}
}

// shareOf returns a bound of one part in parts of available bytes, never
// below the floor. An available figure that is nonsense, zero or negative,
// lands on the floor like any other figure too small to work with.
func shareOf(available, parts int64, from Origin) Bound {
	bytes := available / parts
	if bytes < floorBytes {
		bytes = floorBytes
	}
	return Bound{Bytes: bytes, From: from}
}

// Fits reports whether a read of that many bytes stays within the bound. A
// read of exactly the bound fits; one byte more does not. A read of nothing
// always fits.
func (bound Bound) Fits(bytes int64) bool { return bytes <= bound.Bytes }

// String says the bound the way a person reads it, such as
// "2.0 GiB (from the machine's memory)".
func (bound Bound) String() string {
	return formatBytes(bound.Bytes) + " (from " + bound.From.String() + ")"
}

// unitNames are the binary byte units, from kibibytes up.
var unitNames = [...]string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}

// formatBytes writes a byte count the way a person reads it: "512 B",
// "64.0 MiB", "2.0 GiB". The units go up by 1024 because that is how the
// bound itself is worked out.
func formatBytes(bytes int64) string {
	const step = 1024
	if bytes < step {
		return strconv.FormatInt(bytes, 10) + " B"
	}
	value, index := float64(bytes), 0
	for value >= step && index < len(unitNames) {
		value /= step
		index++
	}
	return strconv.FormatFloat(value, 'f', 1, 64) + " " + unitNames[index-1]
}
