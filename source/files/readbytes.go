package files

// The bytes a read covered, for the engine's event log. See
// internal/readsize for why a source records it instead of the engine
// working it out from the offsets.

// sizeOf sums the sizes of the files an epoch reads.
func sizeOf(files []fileEntry) int64 {
	var n int64
	for _, f := range files {
		n += f.Size
	}
	return n
}

// ReadBytes returns the bytes that the source's last read of (from, to]
// covered. ok is false when the source has not read that range.
func (s *source[T]) ReadBytes(from, to []byte) (int64, bool) { return s.read.ReadBytes(from, to) }

// ReadBytes returns the bytes that the source's last read of (from, to]
// covered. ok is false when the source has not read that range.
func (s *RowsSource) ReadBytes(from, to []byte) (int64, bool) { return s.read.ReadBytes(from, to) }
