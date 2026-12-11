package files

// The bytes a read covered, for the engine's event log. See
// internal/readsize for why a source records it instead of the engine
// working it out from the offsets.

// sizeOf sums the sizes of the files an epoch reads.
func sizeOf(files []fileEntry) int64 {
	var total int64
	for _, entry := range files {
		total += entry.Size
	}
	return total
}

// ReadBytes returns the bytes that the source's last read of
// (fromOffset, toOffset] covered. ok is false when the source has not read
// that range.
func (fileSource *source[T]) ReadBytes(fromOffset, toOffset []byte) (int64, bool) {
	return fileSource.read.ReadBytes(fromOffset, toOffset)
}

// ReadBytes returns the bytes that the source's last read of
// (fromOffset, toOffset] covered. ok is false when the source has not read
// that range.
func (rowsSource *RowsSource) ReadBytes(fromOffset, toOffset []byte) (int64, bool) {
	return rowsSource.read.ReadBytes(fromOffset, toOffset)
}
