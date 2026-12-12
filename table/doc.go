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
// the table's contents: compaction, and commits of empty deltas. It also
// carries the protocol the table needs once it is part of it; see
// "Protocol versions" below.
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
// # Protocol versions
//
// A table records the protocol it needs, so that an older build of stream
// refuses it instead of misreading it. Every commit carries two numbers,
// minReaderVersion and minWriterVersion: the lowest reader version that
// reads the table correctly at that version, and the lowest writer version
// that may append to it. SupportedReaderVersion and SupportedWriterVersion
// are what this build speaks. Reading a commit that asks for more fails in
// readCommit, and claiming one fails in claim; both errors wrap
// ErrUnsupportedProtocol and name the two numbers.
//
// A commit records the protocol the table has with it, so the latest
// commit alone gives the table's protocol, and a checkpoint speaks for
// every version it stands for. The numbers only ever go up: a writer
// carries forward what it read and raises it for the features its own
// commit uses, and a reader or a writer takes the highest of the commits
// it reads. Version 1 is left out of the JSON, so a table that uses no
// registered feature has exactly the log entries it had before any of this
// existed, and a table written before it reads unchanged: a protocol is
// recorded going forward, never guessed from what a table already holds.
//
// Raising the protocol is not a separate step. It is part of the commit
// that first uses the feature, claimed with PutIfAbsent like any other, so
// a crash leaves the table either as it was or fully raised.
//
// Nothing lowers the protocol. A table that used a feature and then
// stopped, because Compact consolidated every retraction away or rewrote
// every block file as JSON Lines, keeps the version it reached. That is
// the safe direction: it can only refuse a build that would in fact have
// coped.
//
// # Registering a format feature
//
// protocolFeatures in protocol.go is the whole registry, and the only
// place a feature is declared. A row names the feature, the reader and
// writer versions a table needs once a commit uses it, and a predicate
// that reports whether a commit about to be claimed uses it. The predicate
// is given the commit and the format version of the data files it adds,
// which is what the writer stored and the commit does not say.
//
// Add a row when a change would make a build released before it read a
// table wrongly or damage one, and raise the version by one past the
// highest already registered. Use a version of its own rather than sharing
// the newest, whenever the change ships separately from the one that last
// raised it: builds exist between the two, and they support the older
// number and not the newer. Sharing a number tells those builds they can
// read something they cannot.
//
// A new data file encoding is registered this way. The columnar block
// format is the third row: it is used by a commit that adds a file whose
// format version is rowblock.Version or higher, so the first commit that
// stores one raises the table's reader version, and a commit that stores
// JSON Lines does not. A later encoding needs a row of its own, with the
// next reader version, and the format version threaded to claim the way
// Writer.commit threads rowFileVersion. Nothing else has to change: the
// carry-forward, the refusal and the crash safety come from the mechanism.
//
// # What older binaries still get wrong
//
// A build released before the protocol existed does not read these numbers
// and cannot be made to refuse anything. What follows is exactly what such
// a build gets wrong, and it is why a table it may still open should be
// compacted rather than checkpointed.
//
// It reads retracted rows as live. This is the only case that is silently
// wrong. On a table whose latest checkpoint was written by Checkpoint and
// whose live files hold a negative weight, a build from before that
// checkpoint recorded retractions takes any checkpoint to mean the files
// are consolidated. RowPreview and RowChunks then hand back the live files
// in order, retracted rows included, and RowPreview's total comes from the
// log while its rows do not. No error is reported anywhere. Compact's
// checkpoints are safe, because compaction really does consolidate.
//
// It fails confusingly on the two newer encodings. A build from before
// dynamic tables decodes a row stored by position as the user's Go type,
// and a build from before the block format decodes a block file as JSON
// Lines. Both report a decode error against a line of a data file rather
// than the real cause, so the table looks corrupt when it is only newer.
//
// It can damage a dynamic table. A build from before dynamic tables
// appends a typed commit to one, which the schema check in this package
// would refuse, and typed and dynamic commits may not mix in one table.
//
// One blind spot survives into the future. A build that predates the
// protocol writes commits with no numbers on them. An ordinary commit of
// that kind costs nothing, because a reader still reads back past it to
// the commit that raised the protocol and refuses there. A checkpoint does
// cost: it ends the backward scan, so the versions after it no longer
// carry the requirement. Compact and Checkpoint from such a build are the
// one way a raised protocol is lost.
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
// # Current limits
//
//   - A Writer, Source or Sink opened before Drop must not be used after it.
//   - The schema of the rows is the user's Go type; there is no schema
//     evolution yet.
//   - Reading a version older than the retention window fails once Vacuum or
//     CleanLog has run: its files or its log entries are gone.
package table
