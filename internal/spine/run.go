package spine

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"strings"
)

// Run file format, version 2. Everything is little-endian.
//
//	header   40 bytes
//	           0  4  magic "STRN"
//	           4  1  format version (2)
//	           5  1  key codec id (0: opaque bytes)
//	           6  1  row codec id (0: opaque bytes)
//	           7  1  block codec id (0: none)
//	           8  2  key group lo
//	          10  2  key group hi
//	          12  8  entry count
//	          20  4  block count
//	          24  4  block size hint
//	          28  8  distinct (key group, key) count
//	          36  4  crc32c of bytes 0..35
//	blocks   each about the block size, never splitting an entry:
//	           payload: repeated uvarint group, uvarint keyLen, key,
//	                    uvarint rowLen, row, varint weight
//	           then 4 bytes crc32c of the payload
//	filter   a Bloom filter over the run's (key group, key) pairs, a power
//	         of two bytes long (bloom.go)
//	index    one record per block: uvarint group, uvarint keyLen, key,
//	         uvarint file offset, uvarint payload length, uvarint entries
//	footer   32 bytes
//	           0  8  index offset
//	           8  4  index length
//	          12  4  crc32c of the index
//	          16  4  filter length; the filter ends where the index starts
//	          20  4  crc32c of the filter
//	          24  1  filter probes per key
//	          25  3  reserved (0)
//	          28  4  magic "STRN"
//
// Version 1 had no filter and no key count, with a 32-byte header and a
// 24-byte footer. A version 1 run is refused, not read: before 1.0 a format
// change is a full refresh (ADR-0023).
//
// The key-group range in the header is the decision the plan asks phase 0
// to make: a run covers a contiguous range of key groups, and entries are
// ordered by key group before key, so moving one group to another machine
// is a bounded range read rather than a rewrite. Nothing in phase 0 needs
// it; phase 2 cannot be built without it.
//
// The block codec id is reserved and always 0. ADR-0015 is not signed off
// for a compression module, so no run is compressed.
const (
	runMagic         = "STRN"
	runVersion       = 2
	codecOpaque      = 0
	blockCodecNone   = 0
	headerSize       = 40
	footerSize       = 32
	defaultBlockSize = 64 << 10
	// runWriteAhead is the default run writer's output buffer, counted by
	// Options.Footprint. Options.WriteAhead sets another.
	runWriteAhead = 1 << 20
	// blockTrailer is the checksum after a block's payload. A block is
	// read as payload plus trailer in one allocation, so the writer keeps
	// the payload this far below the block size: the Go heap rounds an
	// allocation up to a whole number of 8 KiB pages, and a payload of
	// exactly 64 KiB would take nine pages to hold its 64 KiB and four
	// bytes, wasting an eighth of every block the cache holds.
	blockTrailer = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// runWriter writes one run. Entries must arrive in order, each triple once.
// The write path is one goroutine: a run's bytes are a function of the
// entries it was given, and of nothing else, so two runs built from the
// same input are byte-identical at any GOMAXPROCS.
type runWriter struct {
	f         *os.File
	bw        *bufio.Writer
	path      string
	blockSize int

	block   []byte
	firstG  uint16
	firstK  string
	inBlock int

	idx     []byte
	off     int64
	blocks  int
	entries int64
	lo, hi  uint16
	any     bool
	err     error

	// filter is sized for keyBound keys and folded to keys at close. Its
	// bytes are held against cache until then.
	filter   bloomFilter
	keyBound int64
	keys     int64
	lastHash uint64
	cache    *blockCache
	held     int64
}

// newRunWriter starts a run of at most keyBound distinct (key group, key)
// pairs. The bound sizes the filter before the keys are seen; a flush knows
// it from the buffer's entry count and a merge from its runs' key counts.
// The filter's bytes are held against the block cache while the run is
// written.
func newRunWriter(path string, blockSize, writeAhead int, keyBound int64, cache *blockCache) (*runWriter, error) {
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	// The block is reserved whole, so that append's doubling never leaves
	// the writer holding twice the block size and Footprint stays true.
	w := &runWriter{
		f: f, bw: bufio.NewWriterSize(f, writeAhead), path: path,
		blockSize: blockSize, off: headerSize,
		block:  make([]byte, 0, blockSize),
		filter: newBloomFilter(keyBound), keyBound: keyBound, cache: cache,
	}
	if _, err := w.bw.Write(make([]byte, headerSize)); err != nil {
		f.Close()
		return nil, err
	}
	w.held = int64(len(w.filter))
	cache.reserve(w.held)
	return w, nil
}

// abandon gives up a run that will not be closed, after an error. The file
// is left for prune, since no manifest names it.
func (writer *runWriter) abandon() {
	writer.cache.unpin(writer.held)
	writer.held = 0
	writer.f.Close()
}

func (w *runWriter) fail(err error) error {
	if w.err == nil {
		w.err = err
	}
	return w.err
}

// add appends one entry. The caller keeps the order and drops zero weights.
//
// The block is closed *before* the entry that would take it past its size,
// not after, so a payload and its checksum together never exceed the block
// size. A reader allocates the two as one slice, and that slice costs a
// whole number of heap pages.
func (w *runWriter) add(e Entry) error {
	if w.err != nil {
		return w.err
	}
	if len(w.block) > 0 && len(w.block)+tripleBytes(e)+binary.MaxVarintLen64 > w.blockSize-blockTrailer {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	if len(w.block) == 0 {
		w.firstG, w.firstK = e.Group, strings.Clone(e.Key)
	}
	w.block = appendTriple(w.block, e.Group, e.Key, e.Row)
	w.block = binary.AppendVarint(w.block, e.Weight)
	w.addKey(filterHash(e.Group, e.Key))
	w.entries++
	w.inBlock++
	if !w.any || e.Group < w.lo {
		w.lo = e.Group
	}
	if !w.any || e.Group > w.hi {
		w.hi = e.Group
	}
	w.any = true
	return nil
}

// addKey counts a key and sets its filter bits. Entries arrive in order,
// so the rows of one key are adjacent and a key is new exactly when its
// hash differs from the last one. Two adjacent keys with the same 64-bit
// hash count once, which costs nothing: their filter bits are the same.
func (writer *runWriter) addKey(hash uint64) {
	if writer.keys > 0 && hash == writer.lastHash {
		return
	}
	writer.keys++
	writer.lastHash = hash
	writer.filter.add(hash)
}

func (w *runWriter) flushBlock() error {
	if w.err != nil || len(w.block) == 0 {
		return w.err
	}
	var sum [4]byte
	binary.LittleEndian.PutUint32(sum[:], crc32.Checksum(w.block, castagnoli))
	if _, err := w.bw.Write(w.block); err != nil {
		return w.fail(err)
	}
	if _, err := w.bw.Write(sum[:]); err != nil {
		return w.fail(err)
	}
	w.idx = binary.AppendUvarint(w.idx, uint64(w.firstG))
	w.idx = binary.AppendUvarint(w.idx, uint64(len(w.firstK)))
	w.idx = append(w.idx, w.firstK...)
	w.idx = binary.AppendUvarint(w.idx, uint64(w.off))
	w.idx = binary.AppendUvarint(w.idx, uint64(len(w.block)))
	w.idx = binary.AppendUvarint(w.idx, uint64(w.inBlock))
	w.off += int64(len(w.block)) + 4
	w.blocks++
	w.block = w.block[:0]
	w.inBlock = 0
	return nil
}

// close finishes the run, makes it durable and returns its size in bytes.
func (w *runWriter) close() (int64, error) {
	defer w.abandon()
	if err := w.flushBlock(); err != nil {
		return 0, err
	}
	if w.err != nil {
		return 0, w.err
	}
	if w.keys > w.keyBound {
		return 0, w.fail(fmt.Errorf("spine: run %s holds %d keys, more than the %d its filter was sized for", w.path, w.keys, w.keyBound))
	}
	filter := w.filter.foldTo(w.keys)
	w.filter = nil
	if _, err := w.bw.Write(filter); err != nil {
		return 0, w.fail(err)
	}
	idxOff := w.off + int64(len(filter))
	if _, err := w.bw.Write(w.idx); err != nil {
		return 0, w.fail(err)
	}
	var ftr [footerSize]byte
	binary.LittleEndian.PutUint64(ftr[0:], uint64(idxOff))
	binary.LittleEndian.PutUint32(ftr[8:], uint32(len(w.idx)))
	binary.LittleEndian.PutUint32(ftr[12:], crc32.Checksum(w.idx, castagnoli))
	binary.LittleEndian.PutUint32(ftr[16:], uint32(len(filter)))
	binary.LittleEndian.PutUint32(ftr[20:], crc32.Checksum(filter, castagnoli))
	ftr[24] = bloomProbes
	copy(ftr[28:], runMagic)
	if _, err := w.bw.Write(ftr[:]); err != nil {
		return 0, w.fail(err)
	}
	if err := w.bw.Flush(); err != nil {
		return 0, w.fail(err)
	}
	var hdr [headerSize]byte
	copy(hdr[0:], runMagic)
	hdr[4] = runVersion
	hdr[5] = codecOpaque
	hdr[6] = codecOpaque
	hdr[7] = blockCodecNone
	binary.LittleEndian.PutUint16(hdr[8:], w.lo)
	binary.LittleEndian.PutUint16(hdr[10:], w.hi)
	binary.LittleEndian.PutUint64(hdr[12:], uint64(w.entries))
	binary.LittleEndian.PutUint32(hdr[20:], uint32(w.blocks))
	binary.LittleEndian.PutUint32(hdr[24:], uint32(w.blockSize))
	binary.LittleEndian.PutUint64(hdr[28:], uint64(w.keys))
	binary.LittleEndian.PutUint32(hdr[36:], crc32.Checksum(hdr[:36], castagnoli))
	if _, err := w.f.WriteAt(hdr[:], 0); err != nil {
		return 0, w.fail(err)
	}
	if err := w.f.Sync(); err != nil {
		return 0, w.fail(err)
	}
	return idxOff + int64(len(w.idx)) + footerSize, nil
}

// runHeader is the fixed part of a run.
type runHeader struct {
	Lo, Hi    uint16
	Entries   int64
	Blocks    int
	BlockSize int
	// Keys is the count of distinct (key group, key) pairs.
	Keys int64
}

// runReader reads a run. The block index is held as the raw index bytes
// plus the offset of each record: one []byte and one []uint32, so the
// collector sees two pointers however many blocks the run has.
//
// The filter is resident when the cache lets it be: its bytes are held
// against the block cache's budget (blockCache.pin). A run whose filter
// does not fit is read without it, and every lookup probes it as if every
// key might be there.
type runReader struct {
	path   string
	f      *os.File
	id     uint64
	hdr    runHeader
	idx    []byte
	idxOff []uint32
	size   int64

	filter       bloomFilter
	filterProbes int
	cache        *blockCache
}

func openRun(path string, id uint64, cache *blockCache) (*runReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	if size < headerSize+footerSize {
		f.Close()
		return nil, fmt.Errorf("%w: %s is %d bytes", ErrFormat, path, size)
	}
	r := &runReader{path: path, f: f, id: id, size: size, cache: cache}
	var hdr [headerSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		f.Close()
		return nil, err
	}
	if string(hdr[0:4]) != runMagic {
		f.Close()
		return nil, fmt.Errorf("%w: %s: bad header", ErrFormat, path)
	}
	if hdr[4] != runVersion {
		f.Close()
		return nil, fmt.Errorf("%w: %s is run format version %d, and this build reads only version %d; rebuild the state with a full refresh",
			ErrFormat, path, hdr[4], runVersion)
	}
	if crc32.Checksum(hdr[:36], castagnoli) != binary.LittleEndian.Uint32(hdr[36:]) {
		f.Close()
		return nil, fmt.Errorf("%w: %s: header checksum", ErrFormat, path)
	}
	if hdr[7] != blockCodecNone {
		f.Close()
		return nil, fmt.Errorf("%w: %s: block codec %d is not supported", ErrFormat, path, hdr[7])
	}
	r.hdr = runHeader{
		Lo:        binary.LittleEndian.Uint16(hdr[8:]),
		Hi:        binary.LittleEndian.Uint16(hdr[10:]),
		Entries:   int64(binary.LittleEndian.Uint64(hdr[12:])),
		Blocks:    int(binary.LittleEndian.Uint32(hdr[20:])),
		BlockSize: int(binary.LittleEndian.Uint32(hdr[24:])),
		Keys:      int64(binary.LittleEndian.Uint64(hdr[28:])),
	}
	var ftr [footerSize]byte
	if _, err := f.ReadAt(ftr[:], size-footerSize); err != nil {
		f.Close()
		return nil, err
	}
	if string(ftr[28:32]) != runMagic {
		f.Close()
		return nil, fmt.Errorf("%w: %s: bad footer", ErrFormat, path)
	}
	idxOff := int64(binary.LittleEndian.Uint64(ftr[0:]))
	idxLen := int(binary.LittleEndian.Uint32(ftr[8:]))
	if idxOff < headerSize || idxLen < 0 || idxOff+int64(idxLen) != size-footerSize {
		f.Close()
		return nil, fmt.Errorf("%w: %s: index at %d+%d does not fit", ErrFormat, path, idxOff, idxLen)
	}
	r.idx = make([]byte, idxLen)
	if idxLen > 0 {
		if _, err := f.ReadAt(r.idx, idxOff); err != nil {
			f.Close()
			return nil, err
		}
	}
	if crc32.Checksum(r.idx, castagnoli) != binary.LittleEndian.Uint32(ftr[12:]) {
		f.Close()
		return nil, fmt.Errorf("%w: %s: index checksum", ErrFormat, path)
	}
	r.idxOff = make([]uint32, 0, r.hdr.Blocks)
	at := 0
	for range r.hdr.Blocks {
		r.idxOff = append(r.idxOff, uint32(at))
		if _, _, _, _, _, at, err = parseIdx(r.idx, at); err != nil {
			f.Close()
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	if at != len(r.idx) {
		f.Close()
		return nil, fmt.Errorf("%w: %s: %d index bytes left over", ErrFormat, path, len(r.idx)-at)
	}
	if err := r.loadFilter(ftr, idxOff); err != nil {
		f.Close()
		return nil, err
	}
	return r, nil
}

// parseIdx reads one index record at idx[at:].
func parseIdx(idx []byte, at int) (g uint16, key string, off int64, length, count, next int, err error) {
	v, at, err := uvarintAt(idx, at)
	if err != nil {
		return
	}
	if v > 0xFFFF {
		err = fmt.Errorf("%w: index key group %d", ErrFormat, v)
		return
	}
	g = uint16(v)
	if key, at, err = strAt(idx, at); err != nil {
		return
	}
	if v, at, err = uvarintAt(idx, at); err != nil {
		return
	}
	off = int64(v)
	if v, at, err = uvarintAt(idx, at); err != nil {
		return
	}
	length = int(v)
	if v, at, err = uvarintAt(idx, at); err != nil {
		return
	}
	count = int(v)
	return g, key, off, length, count, at, nil
}

// loadFilter checks the footer's filter fields and reads the filter, if the
// cache has room for it.
func (reader *runReader) loadFilter(footer [footerSize]byte, indexOffset int64) error {
	length := int(binary.LittleEndian.Uint32(footer[16:]))
	probes := int(footer[24])
	offset := indexOffset - int64(length)
	if length < bloomMinBytes || length&(length-1) != 0 || offset < headerSize {
		return fmt.Errorf("%w: %s: filter of %d bytes before the index at %d", ErrFormat, reader.path, length, indexOffset)
	}
	if probes < 1 || probes > 64 {
		return fmt.Errorf("%w: %s: filter probes %d", ErrFormat, reader.path, probes)
	}
	if !reader.cache.pin(int64(length)) {
		return nil
	}
	filter := make(bloomFilter, length)
	if _, err := reader.f.ReadAt(filter, offset); err != nil {
		reader.cache.unpin(int64(length))
		return err
	}
	if crc32.Checksum(filter, castagnoli) != binary.LittleEndian.Uint32(footer[20:]) {
		reader.cache.unpin(int64(length))
		return fmt.Errorf("%w: %s: filter checksum", ErrFormat, reader.path)
	}
	reader.filter, reader.filterProbes = filter, probes
	return nil
}

// mayHold reports whether the run may hold the key with this filterHash.
// A run read without its filter may hold any key.
func (reader *runReader) mayHold(hash uint64) bool {
	return reader.filter == nil || reader.filter.mayContain(hash, reader.filterProbes)
}

// Close releases the run's file and gives its filter's bytes back to the
// cache.
func (reader *runReader) Close() error {
	reader.cache.unpin(int64(len(reader.filter)))
	reader.filter = nil
	return reader.f.Close()
}

// Header returns the run's header.
func (r *runReader) Header() runHeader { return r.hdr }

// blockInfo returns the index record of block i.
func (r *runReader) blockInfo(i int) (g uint16, key string, off int64, length, count int) {
	g, key, off, length, count, _, err := parseIdx(r.idx, int(r.idxOff[i]))
	if err != nil {
		panic("spine: corrupt block index: " + err.Error())
	}
	return g, key, off, length, count
}

// blockFirst returns the first (group, key) of block i.
func (r *runReader) blockFirst(i int) (uint16, string) {
	g, key, _, _, _ := r.blockInfo(i)
	return g, key
}

// firstBlockFor returns the first block that can hold (g, key): the one
// before the first block that starts at or after it. The search must stop
// at the first block whose first key *equals* the target, not the last:
// one key's rows can fill several blocks, and several blocks then start
// with the same key. Searching for the last of them skips the rest.
func (r *runReader) firstBlockFor(g uint16, key string) int {
	j := sort.Search(r.hdr.Blocks, func(i int) bool {
		bg, bk := r.blockFirst(i)
		return compareGK(bg, bk, g, key) >= 0
	})
	if j > 0 {
		return j - 1
	}
	return 0
}

// readBlock reads block i and checks its checksum, into a buffer the cache
// has evicted where there is one. The buffer holds the payload and its
// checksum together, and the writer keeps a payload short enough that the
// two fit a whole number of heap pages.
func (r *runReader) readBlock(c *blockCache, i int) ([]byte, error) {
	_, _, off, length, _ := r.blockInfo(i)
	buf := c.take(length + blockTrailer)
	if _, err := r.f.ReadAt(buf, off); err != nil {
		return nil, fmt.Errorf("read %s block %d: %w", r.path, i, err)
	}
	payload := buf[:length]
	if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(buf[length:]) {
		return nil, fmt.Errorf("%w: %s: block %d checksum", ErrFormat, r.path, i)
	}
	return payload, nil
}

// block returns block i, through the cache.
func (r *runReader) block(c *blockCache, i int) ([]byte, error) {
	k := cacheKey{run: r.id, blk: uint32(i)}
	if b, ok := c.get(k); ok {
		return b, nil
	}
	b, err := r.readBlock(c, i)
	if err != nil {
		return nil, err
	}
	c.put(k, b)
	return b, nil
}

// lookup appends the rows this run holds for one key to dst. Weights are
// not resolved here: the caller adds them to what the other runs hold,
// because in a Z-set every run's weight counts.
//
// A row is copied out of the block rather than shared with it. That is
// what bounds the memory of a lookup: the cache may evict and reuse a
// block while this call is still reading later blocks of the same key, and
// a lookup that misses must not leave the collector a block per miss.
func (r *runReader) lookup(c *blockCache, g uint16, key string, dst []Change) ([]Change, error) {
	for i := r.firstBlockFor(g, key); i < r.hdr.Blocks; i++ {
		bg, bk := r.blockFirst(i)
		if compareGK(bg, bk, g, key) > 0 {
			break
		}
		p, err := r.block(c, i)
		if err != nil {
			return dst, err
		}
		for at := 0; at < len(p); {
			e, next, err := decodeEntry(p, at)
			if err != nil {
				return dst, err
			}
			at = next
			switch compareGK(e.Group, e.Key, g, key) {
			case -1:
				continue
			case 1:
				return dst, nil
			}
			dst = append(dst, Change{Row: strings.Clone(e.Row), Weight: e.Weight})
		}
	}
	return dst, nil
}

// startBlockFor returns the first block that can hold key group lo.
func (r *runReader) startBlockFor(lo uint16) int { return r.firstBlockFor(lo, "") }

// endBlockFor returns one past the last block that can hold key group hi.
func (r *runReader) endBlockFor(hi uint16) int {
	return sort.Search(r.hdr.Blocks, func(i int) bool {
		bg, _ := r.blockFirst(i)
		return bg > hi
	})
}

// runScan reads a run in order from a block, stopping after key group hi.
// It streams through its own file handle and its own buffer, so it does not
// disturb the block cache: a compaction reads a run once and must not evict
// the blocks that point lookups are using.
//
// One block buffer is reused for the whole scan. A scan reads its run once
// and nothing caches what it reads, so a fresh allocation per block would
// hand the collector the whole run as garbage: merging the 2 GiB spine the
// memory measurement builds reads about 20 GiB of blocks, and freed spans
// stay resident until the scavenger returns them, which is what put peak
// memory above the budget. The entry cur returns is therefore valid only
// until the next call to next; merger copies the triple it is about to
// yield for that reason.
type runScan struct {
	r      *runReader
	f      *os.File
	br     *bufio.Reader
	blk    int
	lo, hi uint16
	block  []byte
	p      []byte
	at     int
	e      Entry
	serr   error
	done   bool
}

func (r *runReader) openScan(lo, hi uint16, bufSize int) (*runScan, error) {
	s := &runScan{r: r, lo: lo, hi: hi, blk: r.startBlockFor(lo)}
	if s.blk >= r.hdr.Blocks {
		s.done = true
		return s, nil
	}
	f, err := os.Open(r.path)
	if err != nil {
		return nil, err
	}
	_, _, off, _, _ := r.blockInfo(s.blk)
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	// Read ahead no further than the range asks for. Without this a scan
	// of one key group out of a large run still allocates and fills the
	// whole read-ahead buffer, and a bounded range read stops being
	// bounded.
	want := (r.endBlockFor(hi) - s.blk) * (r.hdr.BlockSize + 4096)
	s.f = f
	s.br = bufio.NewReaderSize(f, max(4096, min(bufSize, want)))
	return s, nil
}

func (s *runScan) next() bool {
	for !s.done {
		if s.at < len(s.p) {
			e, next, err := decodeEntry(s.p, s.at)
			if err != nil {
				s.fail(err)
				return false
			}
			s.at = next
			if e.Group > s.hi {
				s.done = true
				return false
			}
			if e.Group < s.lo {
				// The first block of the range may start below it.
				continue
			}
			s.e = e
			return true
		}
		if s.blk >= s.r.hdr.Blocks {
			s.done = true
			return false
		}
		bg, _, _, length, _ := s.r.blockInfo(s.blk)
		if bg > s.hi {
			s.done = true
			return false
		}
		need := length + blockTrailer
		if cap(s.block) < need {
			// Settle on the run's block size at once, so a run whose
			// blocks vary by a few bytes does not reallocate per block.
			s.block = make([]byte, max(need, s.r.hdr.BlockSize))
		}
		buf := s.block[:need]
		if _, err := io.ReadFull(s.br, buf); err != nil {
			s.fail(fmt.Errorf("read %s block %d: %w", s.r.path, s.blk, err))
			return false
		}
		if crc32.Checksum(buf[:length], castagnoli) != binary.LittleEndian.Uint32(buf[length:]) {
			s.fail(fmt.Errorf("%w: %s: block %d checksum", ErrFormat, s.r.path, s.blk))
			return false
		}
		s.p, s.at = buf[:length], 0
		s.blk++
	}
	return false
}

func (s *runScan) fail(err error) {
	if s.serr == nil {
		s.serr = err
	}
	s.done = true
}

func (s *runScan) cur() Entry { return s.e }
func (s *runScan) err() error { return s.serr }

func (s *runScan) close() error {
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}
