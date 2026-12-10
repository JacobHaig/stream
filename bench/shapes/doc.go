// Package shapes measures how the shape of the input changes what it
// costs to ingest it: the same rows as one big file, as a hundred files,
// as a hundred thousand files, as one full load, or as one epoch per row.
//
// Nothing is stored. The input is a storage.Bucket (Gen) whose files do
// not exist: it makes a file's bytes from the seed and the file's index
// when something reads them, one row at a time, and the same seed and
// index always give the same bytes. A file re-read therefore gives the
// same rows and the file source's size and ETag check passes. The tables
// and the checkpoints go in memory by default, and on disk only when
// asked. Both are handed to the engine with engine.WithOpener under
// schemes of this package's own, so nothing is registered process-wide.
//
// # What it reports
//
// For each shape: rows a second; the engine's five steps; the split the
// file source measured inside them (listing, fetching bytes, decoding
// them, and encoding and decoding the offset, see files.MeasureInto);
// allocations per row and per file; and the peak heap and peak disk.
// Across the shapes it fits time = a*files + b*rows + c*epochs and says
// how well that fit holds.
//
// # Reading the numbers
//
// Two things will mislead a reader who does not know them.
//
// The engine's five steps do not line up with the work. A Rows file
// source decodes an epoch's files inside Latest, which the engine counts
// as planning, not as reading, so "plan" holds most of the cost of
// ingesting files. The four columns from the source are the real split.
//
// Every shape is run against a control: the time to make the same bytes
// and throw them away, with no engine at all (Result.GenWall). A shape
// whose wall time is near its control is a measurement of this package,
// not of the engine. Result.Limiter says so when it is.
package shapes
