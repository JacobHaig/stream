package files

import (
	"context"
	"errors"
	"fmt"

	"github.com/uhstray-io/stream/internal/ingeststats"
	"github.com/uhstray-io/stream/row"
)

// What an ingestion does with input it cannot read.
//
// Two settings decide it. The mode says whether bad input stops the
// ingestion or is left out of it; the skip mode says how much is left out
// when it is. They are separate because they answer different questions:
// one is about the promise the pipeline makes, the other about the shape of
// the damage it expects.
//
// Both default to the strict answer. Data that disappears quietly is worse
// than an ingestion that stops and says why, so a pipeline has to ask for
// anything else.
//
// Whatever the mode, input that would break the schema beyond what the
// source can absorb fails the whole ingestion: a new column where the
// evolution mode forbids one, a value that cannot widen into its column
// where the mode forbids that, and a change the schema policy does not
// allow (see schemapolicy.go). Nothing valid is committed under a schema
// that is wrong.

// Mode is what an ingestion does with input it cannot read.
type Mode uint8

const (
	// Strict fails the whole epoch on any bad input, so that none of it is
	// committed. It is the default.
	Strict Mode = iota
	// Permissive ingests everything that reads, leaves out what does not
	// as the skip mode says, and reports what it left out. The valid rows
	// are still committed in one atomic epoch.
	Permissive
)

var modeNames = [...]string{"strict", "permissive"}

func (mode Mode) String() string {
	if int(mode) < len(modeNames) {
		return modeNames[mode]
	}
	return fmt.Sprintf("Mode(%d)", uint8(mode))
}

// IngestMode sets whether bad input fails the ingestion (Strict, the
// default) or is left out of it (Permissive).
func IngestMode(mode Mode) Option { return func(cfg *config) { cfg.ingestMode = mode } }

// SkipMode is how much input Permissive leaves out around a failure.
type SkipMode uint8

const (
	// SkipRecord leaves out only the record that cannot be read. It is the
	// default, and it is right when the damage is one malformed row.
	SkipRecord SkipMode = iota
	// SkipSegment leaves out the piece the failure is in: the range of
	// bytes a large file is read in at a time. The pieces before and after
	// it are kept. In a file read whole there is one segment, the file, so
	// this behaves as SkipFile for it.
	SkipSegment
	// SkipFile gives up on the file at the failure. A file read whole is
	// left out whole. A file too large for that is read in pieces, and the
	// pieces before the damage are kept: this leaves out the piece the
	// failure is in and everything after it, and the report says how many
	// bytes were taken in before it (SkippedInput.Ingested). What is kept
	// is still committed in one epoch, once the file is done with.
	SkipFile
)

var skipNames = [...]string{"record", "segment", "file"}

func (skip SkipMode) String() string {
	if int(skip) < len(skipNames) {
		return skipNames[skip]
	}
	return fmt.Sprintf("SkipMode(%d)", uint8(skip))
}

// SkipBad sets how much input Permissive leaves out around a failure. It
// does nothing in Strict mode, where nothing is left out.
//
// The default, SkipRecord, blanks the line where the decode error starts
// and retries decoding. Errors without a line number, CSV header errors
// and forbidden schema changes still fail the epoch. SkipReporter counts
// skipped records. Use ReportSkippedTo for details of each one.
func SkipBad(skip SkipMode) Option { return func(cfg *config) { cfg.skipMode = skip } }

// DefaultChunkRetries is how often a unit of input that failed is read
// again before the ingestion gives up on it.
const DefaultChunkRetries = 2

// ChunkRetries sets how often a piece or a file that failed is read again
// before the ingestion gives up on it. The default is DefaultChunkRetries.
// A count below zero is treated as none.
//
// A read fails for two kinds of reason, and a retry answers one of them: a
// read that failed because of the backend may well work the second time,
// while input that cannot be decoded will fail the same way however often
// it is read. Both are counted, in SkipStats.Retries, because an operator
// reading that number wants to know how much work the source redid.
func ChunkRetries(count int) Option {
	return func(cfg *config) { cfg.retries, cfg.retriesSet = max(count, 0), true }
}

// SkippedInput is one piece of input an ingestion left out: what was left
// out, where it came from, and why.
type SkippedInput struct {
	// Source is the source's name, File the key of the file.
	Source string
	File   string
	// Unit says whether a record, a segment or a file was left out.
	Unit SkipMode
	// Line is the 1-based line the bad record starts on, counted from the
	// start of the file, or 0 where it is not known.
	Line int
	// Offset is the first byte of what was left out, and Bytes how many
	// were. For a single record both are 0: a record is named by its line.
	Offset, Bytes int64
	// Ingested is how many bytes at the start of the file the epoch keeps
	// while it leaves out the rest. It is 0 unless a file read in pieces is
	// given up partway through.
	Ingested int64
	// Err is why the input could not be read.
	Err error
}

func (skipped *SkippedInput) Error() string {
	where := skipped.File
	if skipped.Line > 0 {
		where = fmt.Sprintf("%s line %d", where, skipped.Line)
	}
	return fmt.Sprintf("files: skipped %s %s: %v", skipped.Unit, where, skipped.Err)
}

func (skipped *SkippedInput) Unwrap() error { return skipped.Err }

// Quarantine is where a source reports input it left out, so that the
// skipped input is a thing the pipeline holds and not only a number in a
// log. With none set, SkipReporter still gives the counts.
//
// It is not the quarantine table the engine keeps beside a table
// (stream.Quarantine). That one holds rows: what a rule rejected, in the
// table's own columns. What is skipped here could not be read into columns.
// It is a place in a file and an error, and it belongs to a source, which
// may feed several tables.
//
// Report is called from the goroutine that decodes an epoch, before the
// epoch commits. It is called again for the same input when an epoch is
// decoded twice (Read after Latest, a retry, or a replay after a crash), so
// an implementation that records each piece of input once keys it by file,
// line and offset. An error from Report fails the epoch: input that was
// meant to be reported and was not is data lost without a trace.
type Quarantine interface {
	Report(ctx context.Context, skipped *SkippedInput) error
}

// ReportSkippedTo makes the source report every piece of input it leaves
// out to quarantine, as well as counting it.
func ReportSkippedTo(quarantine Quarantine) Option {
	return func(cfg *config) { cfg.quarantine = quarantine }
}

// permissive reports whether bad input is left out instead of failing the
// ingestion.
func (cfg *config) permissive() bool { return cfg.ingestMode == Permissive }

// skipsRecords reports whether a record that cannot be decoded is left out
// and the rest of its file read on. Only SkipRecord does that; the wider
// skips leave out the unit the record is in, which the caller handles.
func (cfg *config) skipsRecords() bool { return cfg.permissive() && cfg.skipMode == SkipRecord }

// chunkRetries is how often a failed unit is read again.
func (cfg *config) chunkRetries() int {
	if cfg.retries == 0 && !cfg.retriesSet {
		return DefaultChunkRetries
	}
	return cfg.retries
}

// errSchemaBreak marks an error that no mode may skip: input that would
// leave the source's schema wrong. See schemapolicy.go.
var errSchemaBreak = errors.New("the schema cannot take this input")

// breaksSchema reports whether an error is one that fails the ingestion in
// every mode.
func breaksSchema(err error) bool {
	return errors.Is(err, row.ErrNewColumn) || errors.Is(err, errSchemaBreak)
}

// skipsUnits reports whether the settings leave out a whole piece or file
// around a failure, rather than one record or nothing.
func (cfg *config) skipsUnits() bool {
	return cfg.permissive() && (cfg.skipMode == SkipSegment || cfg.skipMode == SkipFile)
}

// skipsUnit reports whether a unit of input that failed as a whole -- a
// piece or a file that could not be read or decoded -- is left out instead
// of failing the ingestion.
//
// SkipRecord never does: it leaves out one record, and a unit that failed
// as a whole is not one record. So a pipeline that wants a damaged file
// passed over has to say so with SkipSegment or SkipFile.
//
// Only a failure of the input itself is ever skipped. An epoch that was
// cancelled has not found anything wrong with the file, and neither has an
// epoch whose caller failed (see callerError): leaving input out for those
// would commit part of a file that reads perfectly well.
func (cfg *config) skipsUnit(ctx context.Context, err error) bool {
	var caller *callerError
	return cfg.skipsUnits() && ctx.Err() == nil && !breaksSchema(err) && !errors.As(err, &caller)
}

// callerError marks an error that did not come from the input: the engine
// failed on the rows it was given, or the quarantine could not take a
// report. It passes through the code that reads a file on its way out, and
// no mode may take it for damage in the file.
type callerError struct{ error }

func (failed *callerError) Unwrap() error { return failed.error }

// fromCaller marks err, if there is one, as not being about the input.
func fromCaller(err error) error {
	if err == nil {
		return nil
	}
	return &callerError{err}
}

// readUnit reads one unit of input -- a whole file or one piece of a large
// one -- and reads it again after a failure, up to the configured number of
// retries. Every attempt after the first is counted.
func readUnit(ctx context.Context, cfg config, tally *skipTally, read func() error) error {
	err := read()
	for attempt := 0; err != nil && attempt < cfg.chunkRetries(); attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return context.Cause(ctx)
		}
		tally.retried()
		if counts := ingeststats.From(ctx); counts != nil {
			counts.Retries.Add(1)
		}
		err = read()
	}
	return err
}

// reportSkipped counts a piece of input the ingestion left out and hands it
// to the quarantine, if there is one.
func reportSkipped(ctx context.Context, cfg config, tally *skipTally, skipped *SkippedInput) error {
	tally.dropped(skipped.Unit)
	if counts := ingeststats.From(ctx); counts != nil {
		switch skipped.Unit {
		case SkipSegment:
			counts.Segments.Add(1)
		case SkipFile:
			counts.Files.Add(1)
		}
	}
	if cfg.quarantine == nil {
		return nil
	}
	if err := cfg.quarantine.Report(ctx, skipped); err != nil {
		return fromCaller(fmt.Errorf("files: reporting skipped %s %s to the quarantine: %w", skipped.Unit, skipped.File, err))
	}
	return nil
}

// skipRestOfFile reports that an ingestion left out what is left of a file
// it was reading in pieces, and that it will not come back to it.
func skipRestOfFile(ctx context.Context, cfg config, tally *skipTally, source string, part *readCursor, cause error) error {
	return reportSkipped(ctx, cfg, tally, &SkippedInput{Source: source, File: part.File.Key,
		Unit: SkipFile, Offset: part.Done, Bytes: part.File.Size - part.Done,
		Ingested: part.Done, Err: cause})
}

// skipSegment reports that an ingestion left out one piece of a file and
// carried on with the piece after it.
func skipSegment(ctx context.Context, cfg config, tally *skipTally, source string, rng fileRange, cause error) error {
	return reportSkipped(ctx, cfg, tally, &SkippedInput{Source: source, File: rng.file.Key,
		Unit: SkipSegment, Offset: rng.start, Bytes: rng.size(), Err: cause})
}

// skipWholeFile reports that an ingestion left out a whole file it was
// reading in one piece.
func skipWholeFile(ctx context.Context, cfg config, tally *skipTally, source string, file fileEntry, cause error) error {
	return reportSkipped(ctx, cfg, tally, &SkippedInput{Source: source, File: file.Key,
		Unit: SkipFile, Bytes: file.Size, Err: cause})
}
