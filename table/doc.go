// Package table is the stream engine's own table format. A table is a log of
// commits; each commit adds Z-set delta files (rows with integer weights) and
// can remove earlier files. The contents of the table are the sum of the rows
// in its live files.
//
// # Layout
//
// A table lives at a location: any URL that storage.Open accepts (a local
// path, file://, mem:// or s3://). Every function that takes a context opens
// the location with storage.Open, so an opener carried by the context (see
// storage.WithOpener, for example one from s3.Opener with explicit
// credentials) applies to writers, commits and reads alike; sources also
// take one explicitly with Opener. Under it:
//
//	_log/00000000000000000001.json   commit of version 1 (20-digit, zero-padded)
//	_log/00000000000000000002.json   commit of version 2
//	_log/_last                       hint: the latest version, as decimal text
//	data/<version>-<random>.srb      a delta file (see rowblock.Extension)
//	_tags/<name>.json                a tag: a name for one version (see CreateTag)
//
// Every data file is in the columnar block format of table/internal/rowblock: a
// header, then blocks of changes, each a row and its weight. A weight is
// never 0. A dynamic table stores its rows by position against its schema
// (see "Dynamic tables"). A typed table stores each row as one Bytes
// value, the JSON encoding of the user's row type, so that Optimize
// merges its rows without knowing the type.
//
// Builds before protocol version 4 wrote JSON Lines data files too, and
// no build reads those any more: a table such a build wrote is refused
// (see "Protocol versions").
//
// A commit is a JSON object (see Commit): its version, a timestamp, the
// writer (pipeline and table) and the writer's epoch, the files it adds and
// removes, and dataChange. dataChange is false for commits that do not change
// the table's contents: compaction, and commits of empty deltas. It also
// carries the protocol of the build that wrote it; see "Protocol versions"
// below.
//
// # Writing
//
// A Writer writes the data file first and then claims the next version by
// creating its log entry with PutIfAbsent. If another writer took that
// version first, the Writer reads the new commits and tries the next one
// (optimistic concurrency). If the process stops between the two steps, the
// data file is an orphan: no commit names it, so readers never see it. Such
// files are harmless; a later vacuum (phase 3) will delete them.
//
// Commits are idempotent per writer and epoch: a Writer does nothing for an
// epoch that is not later than the last epoch its writer committed. The
// engine relies on this when it replays an epoch after a crash.
//
// After a commit, the Writer replaces _log/_last with the new version. The
// hint is best effort: readers start from it and check forward for later
// versions, and if it is missing they list _log/.
//
// # Reading
//
// Read returns a dynamic table's schema, version, weighted rows and total
// count. Limit caps the number of copies returned. AtEpoch reads the
// version a writer had reached by an epoch. ReadTyped returns a typed
// table's weighted rows. Both report negative totals as corruption.
//
// AtVersion reads an older version by its number, and VersionAt finds the
// version that was current at a time. RowsAt and ChangeRows are sources of
// one version's rows and of a range of versions' changes, for time travel
// in a query (see travel.go). A tag (CreateTag) names a version and keeps
// it from clean-up.
//
// Changes, and Source as a stream.Source, return the change feed: the delta
// of every commit after a given version, skipping commits whose dataChange is
// false. The offset of a Source is a version.
//
// # Protocol versions
//
// Every commit records the protocol of the build that wrote it as two
// numbers, minReaderVersion and minWriterVersion: the lowest reader
// version that reads the table correctly, and the lowest writer version
// that may append to it. SupportedReaderVersion and SupportedWriterVersion
// are what this build speaks, and every commit it writes records exactly
// those. readCommit checks every commit read, by readers and writers
// alike. A commit that asks for a newer reader is refused with
// ErrUnsupportedProtocol. A commit that records an older protocol, or none
// (as before the protocol existed), is refused with ErrOldFormat, whose
// message asks for a full refresh. claim refuses to append to a table that
// asks for a newer writer. None of these reads a data file first, so a
// refused table is never misread.
//
// Before 1.0 there is no compatibility promise (ADR-0023). A change that
// an older build would misread, or that would make this build misread
// what an older one wrote, raises both numbers, and the tables written
// before it are refused until a full refresh rebuilds them. Drop reads no
// commit, so the full refresh works on a refused table. Version 4 is the
// first in which every data file is a block file.
//
// A build released before the protocol existed reads no numbers and
// refuses nothing. Given a table of this version it fails to decode the
// block files and reports a decode error against a data file, rather than
// the real cause. If it appends to the table, its commit records no
// protocol, and this build refuses the table from then on with
// ErrOldFormat: the mix is caught, loudly, and a full refresh rebuilds
// it.
//
// # Dynamic tables
//
// A dynamic table holds row.Row values instead of a Go type. It is written
// with Writer.CommitRows (or RowSink) and read with Read and Rows.
// Changes[row.Row] with AtEpoch yields one writer's changes through a committed
// epoch. It needs the original log and delta files, even after compaction.
//
// Every commit records the schema version its rows use, and a commit that
// changes the schema (and every checkpoint) records the schema itself, so
// SchemaHistory can list the versions. Rows are stored by position, and
// the block format keeps the kind of every value, so a row reads back
// exactly as it was written, and a row written under an older schema is
// the same row under a newer one. The
// schema only grows: appended columns and widened kinds; anything else is a
// breaking change that needs a full refresh. Typed and dynamic commits never
// mix in one table.
//
// # Maintenance
//
// Optimize, Checkpoint, CleanLog and Vacuum keep a table small and quick to
// read without changing what it holds; see maintain.go. Optimize packs small
// live files into larger ones, Checkpoint records the live file set in the
// log, and CleanLog and Vacuum delete what no retained version needs, after a
// retention period. Policy and Maintain decide from the table's measured
// size which of them to run; the engine runs them in the background for the
// tables it manages.
//
// # Current limits
//
//   - A Writer, Source or Sink opened before Drop must not be used after it.
//   - The schema of the rows is the user's Go type; there is no schema
//     evolution yet.
//   - Reading a version older than the retention window fails once Vacuum or
//     CleanLog has run: its files or its log entries are gone. A tagged
//     version is the exception: clean-up keeps what it needs.
package table
