package stream

import (
	"strconv"

	"github.com/uhstray-io/stream/source/files"
)

// Mode determines whether unreadable input fails the epoch.
type Mode = files.Mode

const (
	Strict     = files.Strict     // fail the epoch (default)
	Permissive = files.Permissive // skip unreadable input and commit the rest
)

// IngestMode chooses Strict or Permissive. A schema violation still fails the epoch.
func IngestMode(mode Mode) ReadOption { return FileOption("ingestMode", mode.String()) }

// SkipMode determines how much input to skip after a read failure.
type SkipMode = files.SkipMode

const (
	SkipRecord  = files.SkipRecord  // skip only the bad record (default)
	SkipSegment = files.SkipSegment // skip the piece containing the bad record
	SkipFile    = files.SkipFile    // skip the failing piece and the rest of its file
)

// SkipBad sets how much input to leave out in Permissive mode.
func SkipBad(skip SkipMode) ReadOption { return FileOption("skipMode", skip.String()) }

// ChunkRetries sets how many times to retry a failed file or piece read.
// The default is two. Zero disables retries.
func ChunkRetries(count int) ReadOption { return FileOption("chunkRetries", strconv.Itoa(count)) }

// SchemaPolicy determines when a file source's schema may change.
type SchemaPolicy = files.SchemaPolicy

const (
	EvolveSchema   = files.EvolveSchema   // allow changes permitted by Evolve (default)
	GrowSchemaOnce = files.GrowSchemaOnce // allow changes only on the initial load
	LockSchema     = files.LockSchema     // keep the schema inferred from the sample
)

// WithSchemaPolicy limits when Evolve may change a source's schema.
func WithSchemaPolicy(policy SchemaPolicy) ReadOption {
	return FileOption("schemaPolicy", policy.String())
}

// MemoryBound sets how many raw source bytes to read at once. Larger files
// are read in pieces within one epoch. Omit it to use the node's memory.
func MemoryBound(bytes int64) ReadOption {
	return FileOption("memoryBound", strconv.FormatInt(bytes, 10))
}
