package table

import (
	"errors"

	"github.com/uhstray-io/stream/table/rowblock"
)

// SupportedReaderVersion and SupportedWriterVersion are the protocol
// versions this build of stream speaks. A table records the lowest reader
// version that reads it correctly and the lowest writer version that may
// append to it; reading or writing one that asks for more than these is
// refused with an error that wraps ErrUnsupportedProtocol, instead of
// quietly giving a wrong answer.
//
// Both numbers go up by one when a change to the format would make the
// binaries before it misread or damage a table that uses it. See
// protocolFeatures below, and "Protocol versions" in doc.go.
const (
	SupportedReaderVersion = 3
	SupportedWriterVersion = 3
)

// jsonLinesFormat is version 1 of the data file format: the JSON Lines
// of this package. rowblock.Version is version 2, the columnar one.
const jsonLinesFormat = 1

// ErrUnsupportedProtocol is in the error of a read or a write refused
// because the table asks for a newer version of stream.
var ErrUnsupportedProtocol = errors.New("the table needs a newer version of stream")

// protocolVersions is a table's protocol: the lowest reader version that
// reads it correctly, and the lowest writer version that may append to it.
type protocolVersions struct {
	reader int
	writer int
}

// protocolV1 is the protocol of a table that uses no registered feature,
// and of every table written before the log recorded a protocol at all.
var protocolV1 = protocolVersions{reader: 1, writer: 1}

// protocolOf returns the protocol a commit records. A commit written
// before the protocol existed records neither number, and means
// protocolV1.
func protocolOf(commit Commit) protocolVersions {
	return protocolVersions{
		reader: max(commit.MinReaderVersion, 1),
		writer: max(commit.MinWriterVersion, 1),
	}
}

// highest returns the higher of each of the two versions. A table's
// protocol never goes down, so a reader or a writer takes the highest of
// the commits it reads: a commit from a binary older than the protocol
// records none, and so cannot lower the bar for the commits around it.
func (versions protocolVersions) highest(other protocolVersions) protocolVersions {
	return protocolVersions{
		reader: max(versions.reader, other.reader),
		writer: max(versions.writer, other.writer),
	}
}

// protocolFeature is one feature of the table format that a binary has to
// understand. Writing a commit that uses one raises the table's protocol
// to the versions it needs, and only writing it does: a table that never
// uses a feature keeps the protocol it had.
type protocolFeature struct {
	// name says what the feature is, for whoever reads this table.
	name string
	// needs is the protocol a table has once a commit uses the feature.
	needs protocolVersions
	// usedBy reports whether a commit about to be claimed uses it.
	// fileFormat is the format version of the data files the commit adds
	// (jsonLinesFormat when it adds none).
	usedBy func(commit Commit, fileFormat int) bool
}

// protocolFeatures is the whole registry: every part of the format that
// an older binary gets wrong. Add a row here when a change makes a binary
// released before it read a table wrongly or damage one, and nowhere
// else. "Registering a format feature" in doc.go says how, and
// "What older binaries still get wrong" says which changes were weighed
// and left out.
var protocolFeatures = []protocolFeature{{
	// To a reader before 2 any checkpoint means the live files are
	// consolidated, so it hands out the retracted rows (RowPreview,
	// RowChunks) as if they were still there. A writer needs 2 for the
	// same reason: a checkpoint that keeps the files as they are has to
	// set this field, or it claims a consolidation that did not happen.
	name:  "a checkpoint that keeps retractions",
	needs: protocolVersions{reader: 2, writer: 2},
	usedBy: func(commit Commit, fileFormat int) bool {
		return commit.Checkpoint && commit.Retractions
	},
}, {
	// A reader before 2 decodes every row as the user's Go type, and a
	// dynamic row is an array of values. A writer before 2 appends typed
	// commits to such a table, and the two kinds may not mix in one.
	name:  "rows stored by position against a schema",
	needs: protocolVersions{reader: 2, writer: 2},
	usedBy: func(commit Commit, fileFormat int) bool {
		return commit.SchemaVersion > 0
	},
}, {
	// A reader before 3 decodes a data file as JSON Lines whatever it
	// holds. A writer needs 3 because writing is reading first: it reads
	// the log and, to compact or optimize, the live files themselves.
	name:  "data files in the columnar block format",
	needs: protocolVersions{reader: 3, writer: 3},
	usedBy: func(commit Commit, fileFormat int) bool {
		return len(commit.Adds) > 0 && fileFormat >= rowblock.Version
	},
}}

// withProtocol returns commit with its protocol recorded: was, the
// table's protocol at the version before it, raised by every registered
// feature the commit uses. fileFormat is the format version of the data
// files the commit adds (jsonLinesFormat when it adds none).
func withProtocol(commit Commit, was protocolVersions, fileFormat int) Commit {
	versions := was
	for _, feature := range protocolFeatures {
		if feature.usedBy(commit, fileFormat) {
			versions = versions.highest(feature.needs)
		}
	}
	commit.MinReaderVersion, commit.MinWriterVersion = recordedVersion(versions.reader), recordedVersion(versions.writer)
	return commit
}

// recordedVersion is the number a commit stores for a protocol version.
// Version 1 is stored as 0, which the log leaves out, so that a table
// which uses no registered feature keeps exactly the log entries it had
// before the protocol existed, and a commit of such a table is the same
// bytes whichever build wrote it.
func recordedVersion(version int) int {
	if version <= 1 {
		return 0
	}
	return version
}

// checkReadable fails if this build cannot read a table whose commit at
// version records versions.
func (tableStore *store) checkReadable(versions protocolVersions, version int64) error {
	if versions.reader <= SupportedReaderVersion {
		return nil
	}
	return tableStore.errorf("version %d needs a reader of protocol version %d, and this build of stream reads version %d: %w",
		version, versions.reader, SupportedReaderVersion, ErrUnsupportedProtocol)
}

// checkWritable fails if this build may not append the commit at version
// to a table whose protocol is versions.
func (tableStore *store) checkWritable(versions protocolVersions, version int64) error {
	if versions.writer <= SupportedWriterVersion {
		return nil
	}
	return tableStore.errorf("writing version %d needs a writer of protocol version %d, and this build of stream writes version %d: %w",
		version, versions.writer, SupportedWriterVersion, ErrUnsupportedProtocol)
}
