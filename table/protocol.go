package table

import (
	"errors"
)

// SupportedReaderVersion and SupportedWriterVersion are the protocol
// versions this build of stream speaks. Every commit it writes records
// both. A table whose commits ask for more is refused with an error that
// wraps ErrUnsupportedProtocol, and one whose commits record less with an
// error that wraps ErrOldFormat, instead of quietly giving a wrong answer.
//
// Version 4 is the first in which every data file is in the columnar
// block format of table/internal/rowblock, typed tables included. Tables of
// versions 1 to 3 may hold JSON Lines data files, which no build reads
// any more. Before 1.0 there is no compatibility promise (ADR-0023): a
// change that an older build would misread raises both numbers, and a
// table written before it is rebuilt with a full refresh. See "Protocol
// versions" in doc.go.
const (
	SupportedReaderVersion = 4
	SupportedWriterVersion = 4
)

// ErrUnsupportedProtocol is in the error of a read or a write refused
// because the table asks for a newer version of stream.
var ErrUnsupportedProtocol = errors.New("the table needs a newer version of stream")

// ErrOldFormat is in the error of a read or a write refused because an
// older version of stream wrote the table, in a format this one no longer
// reads. Its data is not lost from the sources: a full refresh drops the
// table and computes it again.
var ErrOldFormat = errors.New("the table was written by an older version of stream, in a format this version no longer reads: run a full refresh of its pipeline to rebuild it")

// protocolVersions is a table's protocol: the lowest reader version that
// reads it correctly, and the lowest writer version that may append to it.
type protocolVersions struct {
	reader int
	writer int
}

// protocolOf returns the protocol a commit records. A commit written
// before the protocol existed records neither number, and means version 1.
func protocolOf(commit Commit) protocolVersions {
	return protocolVersions{
		reader: max(commit.MinReaderVersion, 1),
		writer: max(commit.MinWriterVersion, 1),
	}
}

// highest returns the higher of each of the two versions. A reader or a
// writer takes the highest of the commits it reads.
func (versions protocolVersions) highest(other protocolVersions) protocolVersions {
	return protocolVersions{
		reader: max(versions.reader, other.reader),
		writer: max(versions.writer, other.writer),
	}
}

// withProtocol returns commit with the protocol of this build recorded.
func withProtocol(commit Commit) Commit {
	commit.MinReaderVersion, commit.MinWriterVersion = SupportedReaderVersion, SupportedWriterVersion
	return commit
}

// checkReadable fails unless this build reads a table whose commit at
// version records versions: one older build wrote it, or a newer one.
func (tableStore *store) checkReadable(versions protocolVersions, version int64) error {
	switch {
	case versions.reader > SupportedReaderVersion:
		return tableStore.errorf("version %d needs a reader of protocol version %d, and this build of stream reads version %d: %w",
			version, versions.reader, SupportedReaderVersion, ErrUnsupportedProtocol)
	case versions.reader < SupportedReaderVersion:
		return tableStore.errorf("version %d records protocol version %d, and this build of stream reads version %d: %w",
			version, versions.reader, SupportedReaderVersion, ErrOldFormat)
	}
	return nil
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
