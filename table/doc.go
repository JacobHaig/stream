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
// take one explicitly with WithOpener. Under it:
//
//	_log/00000000000000000001.json   commit of version 1 (20-digit, zero-padded)
//	_log/00000000000000000002.json   commit of version 2
//	_log/_last                       hint: the latest version, as decimal text
//	data/<version>-<random>.jsonl    a delta file
//
// A data file of a typed table is JSON Lines: each line is one change,
// {"w": <weight>, "r": <row>}, where the row is the JSON encoding of the
// user's row type. A weight is never 0.
//
// A data file of a dynamic table is one of two formats, and the reader
// tells them apart by the file's first byte:
//
//   - version 1, JSON Lines as above, with the row encoded by position
//     (see rowcodec.go). Tables written before December 2026 hold these,
//     and Compact still writes them;
//   - version 2, the columnar block format of table/rowblock, which
//     starts with a NUL. New commits write this. It stores the same
//     changes in a fraction of the bytes: about 5 bytes a change for
//     narrow integer rows against 41, and about 10 against 64 for the
//     rows an AUTO CDC table commits.
//
// Both are always read, so no table has to be rewritten, and a table may
// hold files of both. The file name does not say which format a file is
// in; its first bytes do.
//
// A commit is a JSON object (see Commit): its version, a timestamp, the
// writer (pipeline and table) and the writer's epoch, the files it adds and
// removes, and dataChange. dataChange is false for commits that do not change
// the table's contents: compaction, and commits of empty deltas.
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
// Snapshot and SnapshotBatch return the current contents: they consolidate
// the rows of every live file. A row whose total weight is negative means
// the table is corrupt, and they return an error.
//
// Changes, and Source as a stream.Source, return the change feed: the delta
// of every commit after a given version, skipping commits whose dataChange is
// false. The offset of a Source is a version.
//
// # Dynamic tables
//
// A dynamic table holds row.Row values instead of a Go type. It is written
// with Writer.CommitRows (or RowSink) and read with RowSnapshot and Rows.
// Every commit records the schema version its rows use, and a commit that
// changes the schema (and every checkpoint) records the schema itself, so
// SchemaHistory can list the versions. Rows are stored by position as
// {"w": <weight>, "r": [<values>]} with a kind-preserving value encoding
// (see rowcodec.go), so a row reads back exactly as it was written, and a
// row written under an older schema is the same row under a newer one. The
// schema only grows: appended columns and widened kinds; anything else is a
// breaking change that needs a full refresh. Typed and dynamic commits never
// mix in one table.
//
// # Compaction
//
// Compact writes one consolidated file with the current contents, and a
// dataChange=false commit that removes the old live files and is marked as a
// checkpoint. Readers that rebuild the live file set stop reading the log
// backwards at the latest checkpoint, so compaction also keeps snapshot reads
// short. Compaction does not delete the removed files, because the change
// feed of older versions still reads them.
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
// # Limits of version 1
//
//   - A Writer, Source or Sink opened before Drop must not be used after it.
//   - The schema of the rows is the user's Go type; there is no schema
//     evolution yet.
//   - Reading a version older than the retention window fails once Vacuum or
//     CleanLog has run: its files or its log entries are gone.
package table
