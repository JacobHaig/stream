package shapes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Format is the format of the generated files.
type Format string

// The formats a Gen writes.
const (
	JSONLines Format = "json" // one JSON object per line
	CSV       Format = "csv"  // a header line, then rows
)

// Ext is the file extension of a format.
func (format Format) Ext() string {
	if format == CSV {
		return "csv"
	}
	return "jsonl"
}

// genEpoch is the modification time every generated file reports. It is a
// fixed point in time so that a file looks the same on every run; the
// source checks the ETag anyway, which is never empty here.
var genEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// DefaultWidth is the row width the harness uses unless told otherwise.
const DefaultWidth = 128

// Gen is a storage.Bucket whose files do not exist: it makes each file's
// bytes up when they are read, from the seed and the file's index. The
// same seed and index always give the same bytes, so a file re-read gives
// the same rows and the source's size and ETag check passes.
//
// A Gen holds nothing per file. The only bytes it keeps are those of the
// rows being handed to a reader right now, one row at a time, so a matrix
// over a hundred thousand files costs no more memory than one over one.
//
// Files become visible in order: Reveal(n) makes the first n files
// visible, and a listing finds exactly those. That is how the harness
// delivers a backlog in epochs without writing anything.
//
// Every method is safe for concurrent use. The bucket is read-only: Put,
// PutIfAbsent and Delete fail.
type Gen struct {
	seed    uint64
	files   int
	rows    int // rows per file
	width   int // bytes per row, newline included
	format  Format
	keyLen  int    // digits in a file key, so keys sort in file order
	header  []byte // the CSV header line; nil for JSON Lines
	visible atomic.Int64
}

// NewGen returns a bucket of files files, each of rows rows of width
// bytes, in the given format. MinWidth says how small width may be for
// this many rows: wider ids and timestamps need a wider row.
func NewGen(seed uint64, files, rows, width int, format Format) (*Gen, error) {
	if files <= 0 || rows <= 0 {
		return nil, fmt.Errorf("shapes: %d files of %d rows: both must be above zero", files, rows)
	}
	if format != CSV && format != JSONLines {
		return nil, fmt.Errorf("shapes: unknown format %q", format)
	}
	if least := MinWidth(files, rows, format); width < least {
		return nil, fmt.Errorf("shapes: row width %d is too small for %d files of %d rows: at least %d",
			width, files, rows, least)
	}
	gen := &Gen{seed: seed, files: files, rows: rows, width: width, format: format,
		keyLen: len(strconv.Itoa(files - 1))}
	if format == CSV {
		gen.header = []byte("id,key,ts,amount,page,pad\n")
	}
	return gen, nil
}

// MinWidth is the smallest row width NewGen accepts for a shape: the
// widest a row's fields can be, plus what encloses them. The id and the
// timestamp grow with the number of rows, so a bigger shape needs a
// wider row.
func MinWidth(files, rows int, format Format) int {
	maxID := int64(files)*int64(rows) - 1
	// "{"id":" + id + ",\"key\":\"k" + 4 + "\",\"ts\":" + ts +
	// ",\"amount\":" + 7 + ",\"page\":\"" + 6 + "\",\"pad\":\"" + 1 pad
	// + "\"}" + newline.
	fixed := 6 + 9 + 7 + 10 + 9 + 9 + 3
	if format == CSV {
		fixed = 5 + 1 + 1 // five commas, the "k" of the key, the newline
	}
	return fixed + digits(maxID) + 4 + digits(1700000000000+maxID*1000) + 7 + 6 + 1
}

// digits is how many decimal digits v needs (at least one).
func digits(number int64) int {
	digitCount := 1
	for number >= 10 {
		number /= 10
		digitCount++
	}
	return digitCount
}

// Files is how many files the bucket can show, Rows how many rows each
// has, and Bytes the total size of them all.
func (gen *Gen) Files() int { return gen.files }
func (gen *Gen) Rows() int  { return gen.rows }
func (gen *Gen) Bytes() int64 {
	return int64(gen.files) * (int64(len(gen.header)) + int64(gen.rows)*int64(gen.width))
}

// Reveal makes the first n files visible to List, Stat and Open; the
// rest do not exist yet. It only ever moves forward, because a file
// source may read any file it has already listed.
func (gen *Gen) Reveal(upto int) {
	upto = min(max(upto, 0), gen.files)
	for {
		was := gen.visible.Load()
		if int64(upto) <= was || gen.visible.CompareAndSwap(was, int64(upto)) {
			return
		}
	}
}

// Visible is how many files Reveal has made visible.
func (gen *Gen) Visible() int { return int(gen.visible.Load()) }

// Key is the key of file i, zero padded so that keys sort in file order.
//
// A listing of a hundred thousand files calls this a hundred thousand
// times inside the span being measured, so it builds the key by hand
// rather than with fmt: one allocation, the string itself.
func (gen *Gen) Key(file int) string {
	buf := make([]byte, 0, keyPrefixLen+gen.keyLen+1+4)
	buf = append(buf, keyPrefix...)
	for p := gen.keyLen - 1; p >= 0; p-- {
		shifted := file
		for range p {
			shifted /= 10
		}
		buf = append(buf, byte('0'+shifted%10))
	}
	buf = append(buf, '.')
	return string(append(buf, gen.format.Ext()...))
}

const keyPrefix = "part-"
const keyPrefixLen = len(keyPrefix)

// index returns the file a key names, or false.
func (gen *Gen) index(key string) (int, bool) {
	if len(key) != keyPrefixLen+gen.keyLen+1+len(gen.format.Ext()) || key[:keyPrefixLen] != keyPrefix {
		return 0, false
	}
	file, err := strconv.Atoi(key[keyPrefixLen : keyPrefixLen+gen.keyLen])
	if err != nil || file < 0 || file >= int(gen.visible.Load()) {
		return 0, false
	}
	return file, true
}

// fileSize is the size of every file: the header, then the rows.
func (gen *Gen) fileSize() int64 { return int64(len(gen.header)) + int64(gen.rows)*int64(gen.width) }

// info describes file i without making its bytes. Like Key, it is called
// once a file for every listing, so it builds the ETag by hand too.
func (gen *Gen) info(file int) storage.ObjectInfo {
	hash := mix(gen.seed ^ uint64(file)*0x9E3779B97F4A7C15)
	var tag [16]byte
	for d := range tag {
		tag[15-d] = "0123456789abcdef"[hash>>(4*uint(d))&15]
	}
	return storage.ObjectInfo{Key: gen.Key(file), Size: gen.fileSize(), ModTime: genEpoch, ETag: string(tag[:])}
}

// List implements storage.Bucket: the visible files, in key order.
func (gen *Gen) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(storage.ObjectInfo{}, err)
			return
		}
		visible := int(gen.visible.Load())
		for i := range visible {
			info := gen.info(i)
			if prefix != "" && len(info.Key) >= len(prefix) && info.Key[:len(prefix)] != prefix {
				continue
			}
			if !yield(info, nil) {
				return
			}
		}
	}
}

// Stat implements storage.Bucket.
func (gen *Gen) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return storage.ObjectInfo{}, err
	}
	file, found := gen.index(key)
	if !found {
		return storage.ObjectInfo{}, fmt.Errorf("shapes: %q: %w", key, storage.ErrNotExist)
	}
	return gen.info(file), nil
}

// Open implements storage.Bucket. The reader makes the file's bytes as it
// goes and never holds more than one row.
func (gen *Gen) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, found := gen.index(key)
	if !found {
		return nil, fmt.Errorf("shapes: %q: %w", key, storage.ErrNotExist)
	}
	return &fileReader{gen: gen, file: file}, nil
}

// errReadOnly is what the write methods return.
var errReadOnly = errors.New("shapes: the generated bucket is read-only")

func (gen *Gen) Put(context.Context, string, io.Reader) error         { return errReadOnly }
func (gen *Gen) PutIfAbsent(context.Context, string, io.Reader) error { return errReadOnly }
func (gen *Gen) Delete(context.Context, string) error                 { return errReadOnly }

// Revision implements storage.Revisioner: the token is the number of
// visible files, which is the only thing that changes the set of keys. It
// lets the source skip a listing while nothing new has arrived, as it
// would against a real folder.
func (gen *Gen) Revision(_ context.Context, _, _ string) (string, error) {
	return "gen-" + strconv.FormatInt(gen.visible.Load(), 10), nil
}

var _ storage.Bucket = (*Gen)(nil)
var _ storage.Revisioner = (*Gen)(nil)

// fileReader hands out one file's bytes: the header, then one row at a
// time. buf is its own scratch, so the bucket's header is only ever read.
type fileReader struct {
	gen  *Gen
	file int
	row  int    // the next row to make
	head bool   // the header has been handed over (or there is none)
	buf  []byte // the row being handed over
	pend []byte // of it, or of the header, what is not delivered yet
}

func (reader *fileReader) Read(destination []byte) (int, error) {
	delivered := 0
	for delivered < len(destination) {
		if len(reader.pend) == 0 {
			switch {
			case !reader.head:
				reader.head, reader.pend = true, reader.gen.header
			case reader.row < reader.gen.rows:
				reader.buf = reader.gen.appendRow(reader.buf[:0], reader.file, reader.row)
				reader.row, reader.pend = reader.row+1, reader.buf
			case delivered == 0:
				return 0, io.EOF
			default:
				return delivered, nil
			}
			continue
		}
		copied := copy(destination[delivered:], reader.pend)
		delivered, reader.pend = delivered+copied, reader.pend[copied:]
	}
	return delivered, nil
}

func (reader *fileReader) Close() error { return nil }

// pages are the values of the page column, one of the few fields that
// repeat, so that a group-by over the rows has something to group.
var pages = [...]string{"home", "cart", "pay", "search", "help", "news", "login", "about"}

// appendRow appends row `row` of file `file` to dst. Every row of a shape
// is exactly width bytes: the fields are written first and a pad field
// fills the rest, so a file's size is known without making it.
func (gen *Gen) appendRow(dst []byte, file, row int) []byte {
	hash := mix(gen.seed ^ uint64(file)*0x9E3779B97F4A7C15 ^ uint64(row)*0xBF58476D1CE4E5B9)
	rowID := int64(file)*int64(gen.rows) + int64(row)
	start := len(dst)
	if gen.format == CSV {
		dst = strconv.AppendInt(dst, rowID, 10)
		dst = append(dst, ",k"...)
		dst = appendDigits(dst, hash%10000)
		dst = append(dst, ',')
		dst = strconv.AppendInt(dst, 1700000000000+rowID*1000, 10)
		dst = append(dst, ',')
		dst = strconv.AppendFloat(dst, float64(hash%1000000)/100, 'f', 2, 64)
		dst = append(dst, ',')
		dst = append(dst, pages[hash%uint64(len(pages))]...)
		dst = append(dst, ',')
	} else {
		dst = append(dst, `{"id":`...)
		dst = strconv.AppendInt(dst, rowID, 10)
		dst = append(dst, `,"key":"k`...)
		dst = appendDigits(dst, hash%10000)
		dst = append(dst, `","ts":`...)
		dst = strconv.AppendInt(dst, 1700000000000+rowID*1000, 10)
		dst = append(dst, `,"amount":`...)
		dst = strconv.AppendFloat(dst, float64(hash%1000000)/100, 'f', 2, 64)
		dst = append(dst, `,"page":"`...)
		dst = append(dst, pages[hash%uint64(len(pages))]...)
		dst = append(dst, `","pad":"`...)
	}
	// Pad to the row width. The tail is 1 byte for CSV (the newline) and
	// 3 for JSON Lines (a quote, a brace and the newline). MinWidth
	// guarantees there is room, and the pad bytes are letters, which need
	// no escaping in either format.
	tail := 1
	if gen.format != CSV {
		tail = 3
	}
	for i := len(dst) - start; i < gen.width-tail; i++ {
		dst = append(dst, 'a'+byte(hash>>uint(i%56)&15))
	}
	if gen.format != CSV {
		dst = append(dst, '"', '}')
	}
	return append(dst, '\n')
}

// appendDigits appends v as exactly 4 digits, zero padded.
func appendDigits(dst []byte, number uint64) []byte {
	return append(dst, byte('0'+number/1000%10), byte('0'+number/100%10), byte('0'+number/10%10), byte('0'+number%10))
}

// mix is splitmix64's finalizer: a cheap hash that spreads a counter.
func mix(counter uint64) uint64 {
	counter += 0x9E3779B97F4A7C15
	counter = (counter ^ (counter >> 30)) * 0xBF58476D1CE4E5B9
	counter = (counter ^ (counter >> 27)) * 0x94D049BB133111EB
	return counter ^ (counter >> 31)
}
