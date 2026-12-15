package lineage

import (
	"slices"
	"strings"
	"time"
)

// Version is the runtime lineage of one committed table version: the
// epochs that produced it, and exactly what each of them read.
//
// It is derived from the pipeline's checkpoints, which already record the
// offset range of every source in every epoch and which tables committed in
// it. Nothing extra is written while a pipeline runs.
type Version struct {
	// Schema is the pipeline that wrote the version.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Version is the table's version number, as its log counts them.
	Version int64 `json:"version"`
	// Fingerprint is the definition the version was written under.
	Fingerprint string `json:"fingerprint,omitempty"`
	// Epochs are the epochs that contributed to this version, in order.
	Epochs []Epoch `json:"epochs"`
}

// Epoch is one epoch that contributed to a version.
type Epoch struct {
	Epoch uint64    `json:"epoch"`
	Time  time.Time `json:"time,omitzero"`
	// Cause is CauseRecompute or CauseRefresh when the epoch was not an
	// ordinary one, and empty when it was.
	Cause string `json:"cause,omitempty"`
	// Reads are what each source gave the epoch, sorted by source name.
	Reads []Read `json:"reads,omitempty"`
}

// The causes an epoch can have beyond the ordinary one.
const (
	CauseRecompute = "recompute"
	CauseRefresh   = "refresh"
)

// Read is the range one source was read over in one epoch, and the files
// that range names.
type Read struct {
	Source string `json:"source"`
	// From and Upto are the source's offsets, the range (From, Upto].
	// They are opaque bytes, as the source wrote them; a nil From is the
	// beginning of the source.
	From []byte `json:"from,omitempty"`
	Upto []byte `json:"to,omitempty"`
	// Files are the inputs the source read in that range, sorted by key.
	Files []File `json:"files,omitempty"`
	// Note says why Files is empty for a source that cannot name its
	// inputs, so an empty list is never mistaken for "it read nothing".
	Note string `json:"note,omitempty"`
}

// File is one input a source read.
type File struct {
	Key  string `json:"key"`
	Size int64  `json:"size,omitempty"`
	// Version is the backend's version tag for the file (an ETag), empty
	// where the backend has none.
	Version string    `json:"version,omitempty"`
	ModTime time.Time `json:"mtime,omitzero"`
}

// Files returns every file the version read, each once, sorted by source
// and key. A file read by two epochs of the version appears once: an epoch
// replayed after a crash contributes its files exactly once, because the
// epoch's offset range decides them and that range is fixed before the
// epoch runs.
func (version *Version) Files() []Read {
	byName := map[string][]File{}
	var names []string
	for _, epoch := range version.Epochs {
		for _, read := range epoch.Reads {
			if _, seen := byName[read.Source]; !seen {
				names = append(names, read.Source)
			}
			byName[read.Source] = append(byName[read.Source], read.Files...)
		}
	}
	slices.Sort(names)
	out := make([]Read, 0, len(names))
	for _, name := range names {
		out = append(out, Read{Source: name, Files: SortFiles(byName[name])})
	}
	return out
}

// SortFiles puts files in key order and drops a repeated key.
func SortFiles(files []File) []File {
	slices.SortFunc(files, func(left, right File) int { return strings.Compare(left.Key, right.Key) })
	return slices.CompactFunc(files, func(left, right File) bool { return left.Key == right.Key })
}
