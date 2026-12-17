package lineage

import (
	"slices"
	"strings"
	"time"
)

// Version is the runtime lineage of one committed table version: the
// epochs that produced it, and exactly what each of them read.
//
// It is built by Versions from the EpochRead records beside the table,
// joined to the table's own log. A table whose pipeline never asked for
// capture has versions with no epochs: the records were never written,
// and nothing else records which files an epoch read.
type Version struct {
	// Schema is the pipeline that wrote the version.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Version is the table's version number, as its log counts them.
	Version int64 `json:"version"`
	// DefinitionFingerprint is the definition the version was written
	// under. It is not the contract's fingerprint: either changes without
	// the other.
	DefinitionFingerprint string `json:"definition_fingerprint,omitempty"`
	// Contract is the data contract the version was written under. It is
	// nil when the table declared none then, and in what Versions returns:
	// contracts are recorded in the lake's catalog and not beside the
	// table, so `stream lineage` and the HTTP API fill it in.
	Contract *ContractInForce `json:"contract,omitempty"`
	// Epochs are the epochs that contributed to this version, in order.
	Epochs []Epoch `json:"epochs"`
}

// ContractInForce names the data contract one table version was written
// under. A version is joined to it by AfterTableVersion, never by a
// fingerprint.
type ContractInForce struct {
	// Version is the contract version, "major.minor".
	Version string `json:"version"`
	// ContractFingerprint is the digest of what the contract promises.
	ContractFingerprint string `json:"contract_fingerprint"`
	// AfterTableVersion is the table version the contract took effect
	// after; 0 means it has held since the table's first version.
	AfterTableVersion int64 `json:"after_table_version"`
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

// Read is what one source gave one table in one epoch: the files the
// epoch's offset range covered, and whether that range began at the
// source's start.
type Read struct {
	Source string `json:"source"`
	// FromStart says the epoch read this source from its beginning rather
	// than from where the epoch before it stopped, which is what a
	// recompute and the first epoch after a full refresh do. Such an
	// epoch covers what the epochs before it read, so a reader counts it
	// instead of them, not as well as them.
	//
	// The offsets themselves are not kept: they are opaque bytes that
	// only the source can read, they are large, and the files below are
	// what they were resolved to.
	FromStart bool `json:"from_start,omitempty"`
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

// EpochRead is the record a pipeline leaves beside a table for one epoch:
// what that epoch read for that table. It is the one thing lineage writes
// while a pipeline runs, and it is written in the epoch's sync group,
// before the table's own log entry, so it is durable with the epoch and
// never arrives after the version it describes.
//
// It is keyed by epoch and not by version because the epoch is fixed
// before the epoch runs and a version number is not. A reader joins the
// two through the table's log, whose commits carry the epoch that wrote
// each version.
type EpochRead struct {
	Epoch    uint64    `json:"epoch"`
	Time     time.Time `json:"time,omitzero"`
	Pipeline string    `json:"pipeline"`
	Table    string    `json:"table"`
	// DefinitionFingerprint is the table's definition in this epoch.
	DefinitionFingerprint string `json:"definition_fingerprint,omitempty"`
	// Cause is empty for an ordinary epoch, or CauseRecompute or
	// CauseRefresh.
	Cause string `json:"cause,omitempty"`
	// Reads are the sources this table read, sorted by name. A table that
	// reads no source directly writes no record: what it rests on is the
	// versions of the tables it reads, which the graph follows.
	Reads []Read `json:"reads,omitempty"`
}

// Empty reports whether the record says nothing. An epoch that read nothing
// for the table writes no record. An empty one takes the place of the record
// of an epoch that never committed, once a later epoch has replaced it.
func (read *EpochRead) Empty() bool {
	for _, source := range read.Reads {
		if len(source.Files) > 0 || source.Note != "" {
			return false
		}
	}
	return true
}
