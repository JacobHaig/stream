// Package spine is a prototype of the disk-backed operator state store of
// phase 0 of the distributed compute plan
// (plans/development/2026-12-09-distributed-compute-plan.md, prototype P1).
// It is standalone: nothing in the engine or in internal/dataflow uses it,
// and it does not depend on them.
//
// # What it is
//
// A spine holds a Z-set of entries (key group, key, row, weight), sorted by
// that triple. Entries arrive through Add into a write buffer bounded by a
// byte budget. When the buffer is full it is sorted, consolidated and
// written to disk as one immutable, sorted run file. Runs are merged in
// levels: merging is Z-set addition, so equal triples have their weights
// added and a triple whose weight reaches zero disappears. A full scan of
// the spine is therefore the same Z-set as a map built from the same input,
// however the runs happen to be split.
//
// Runs are the checkpoint. Checkpoint flushes the buffer, makes every run
// durable, and writes a manifest naming the runs of each level. Open reads
// the newest manifest that is intact and whose runs are all present. A run
// is never changed after it is written, so a crash at any point leaves
// either the previous manifest's runs untouched, or files that no manifest
// names. The latter are deleted by the next prune.
//
// # Z-set reads, not LSM reads
//
// This is not a log-structured merge tree in one important way. In an LSM
// the newest run that holds a key wins, so a point lookup can stop at the
// first hit. Here the weights of a triple add up across every run, so a
// lookup must read every run that can hold the key, and the order it reads
// them in does not matter. Get sums over all levels.
//
// What a lookup can skip is a run that cannot hold the key. Each run
// carries a Bloom filter over its (key group, key) pairs (bloom.go), so a
// lookup across many runs probes the runs that hold the key and, at the
// filter's false-positive rate, under one in a hundred of the rest.
//
// # Memory
//
// The resident path holds no Go object per row. The write buffer is one
// byte arena plus a slice of fixed-size records; a cached block is one
// []byte, and so is a run's filter, held against the block cache's
// budget. Keys and rows handed out by Scan and by the iterators share that
// memory instead of being copied, in the style of
// internal/dataflow/state.go. The garbage collector therefore scans a
// handful of slice headers however many entries the spine holds, which is
// what the plan's GC risk turns on.
//
// # Borrowing rules
//
// A Spine is not safe for concurrent use; one goroutine owns it, as one
// goroutine owns an operator's state today. The Entry values yielded by
// Scan share memory with the spine and are valid only until the next step
// of that scan: a scan reads each run through one reused block buffer, so
// that reading a whole spine does not hand the collector the whole spine
// as garbage. Copy a key or a row that has to outlive the step it came
// from, as the tests do with strings.Clone. Get copies what it returns, so
// a bag is safe to keep.
package spine
