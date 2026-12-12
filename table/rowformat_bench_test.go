package table

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// The arena for unit I5: every candidate data-file encoding, measured on
// the same three row shapes, for size, encode speed and decode speed.
//
//	go test ./table -run XXX -bench 'BenchmarkFormat' -benchmem
//	go test ./table -run TestFormatSizes -v     # sizes, no lock needed
//
// The shapes mirror what the pipelines of bench/storagebytes really
// store; the sizes the command reports for version 1 (40.89, 167.07 and
// 64.02 bytes a change) are within a byte of what shapeV1 costs here, so
// these rows stand in for the real ones.

// formatShape is one row shape of the arena.
type formatShape struct {
	name    string
	changes zset.Batch[row.Row]
}

// formatShapes builds the three shapes, with count changes each.
func formatShapes(count int) []formatShape {
	return []formatShape{
		{"narrow", narrowChanges(count)},
		{"wide", wideChanges(count)},
		{"cdc", cdcChanges(count)},
	}
}

// narrowChanges is four integer columns: a counter, a random user, a
// latency and a timestamp in milliseconds that steps by 7.
func narrowChanges(count int) zset.Batch[row.Row] {
	source := rand.New(rand.NewPCG(42, 1))
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	builder := &row.Builder{}
	out := make(zset.Batch[row.Row], 0, count)
	for index := range count {
		builder.SetInt(0, int64(index))
		builder.SetInt(1, 1+source.Int64N(1000))
		builder.SetInt(2, 5+source.Int64N(400))
		builder.SetInt(3, start+int64(index)*7)
		out = append(out, zset.Change[row.Row]{Row: builder.Row(), Weight: 1})
	}
	return out
}

// wideChanges is a page view: ten columns, mostly short strings from
// small value sets, with a session id and a nested object that are not.
func wideChanges(count int) zset.Batch[row.Row] {
	source := rand.New(rand.NewPCG(42, 2))
	pages := []string{"/", "/home", "/search", "/cart", "/checkout", "/pay", "/account", "/help", "/blog", "/login"}
	countries := []string{"nl", "de", "be", "fr", "us", "gb", "es", "it", "se", "pl", "jp", "br"}
	devices := []string{"mobile", "mobile", "mobile", "desktop", "desktop", "tablet", "bot"}
	referrers := []string{"https://search.example/", "https://social.example/", "https://news.example/a"}
	cities := []string{"Amsterdam", "Berlin", "Brussels", "Paris", "Austin", "London", "Madrid"}
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	builder := &row.Builder{}
	out := make(zset.Batch[row.Row], 0, count)
	for index := range count {
		if index%200 == 199 {
			builder.SetNull(0)
		} else {
			builder.SetInt(0, 1+source.Int64N(1000))
		}
		builder.SetString(1, strconv.FormatUint(source.Uint64()>>20, 36))
		builder.SetString(2, pages[source.IntN(len(pages))])
		if source.IntN(3) > 0 {
			builder.SetString(3, referrers[source.IntN(len(referrers))])
		} else {
			builder.SetNull(3)
		}
		builder.SetString(4, countries[source.IntN(len(countries))])
		builder.SetString(5, devices[source.IntN(len(devices))])
		builder.SetString(6, start.Add(time.Duration(index)*7*time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
		builder.SetInt(7, 5+source.Int64N(400))
		builder.SetString(8, fmt.Sprintf(`{"lat":%.5f,"lon":%.5f,"city":%q}`,
			float64(source.IntN(18000000)-9000000)/100000, float64(source.IntN(36000000)-18000000)/100000,
			cities[source.IntN(len(cities))]))
		builder.SetString(9, "c"+strconv.Itoa(source.IntN(50)))
		out = append(out, zset.Change[row.Row]{Row: builder.Row(), Weight: 1})
	}
	return out
}

// cdcChanges is the delta an AUTO CDC table commits: five columns, and
// about four changes in ten a retraction of the row being replaced.
func cdcChanges(count int) zset.Batch[row.Row] {
	source := rand.New(rand.NewPCG(42, 3))
	countries := []string{"nl", "de", "be", "fr", "us", "gb", "es", "it", "se", "pl", "jp", "br"}
	tiers := []string{"free", "free", "free", "pro", "team"}
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	builder := &row.Builder{}
	out := make(zset.Batch[row.Row], 0, count)
	for index := range count {
		id := 1 + int64(index%1000)
		builder.SetInt(0, id)
		builder.SetString(1, "user-"+strconv.FormatInt(id, 10))
		builder.SetString(2, countries[source.IntN(len(countries))])
		builder.SetString(3, tiers[int(id)%len(tiers)])
		builder.SetString(4, start.Add(time.Duration(index/40)*time.Second).Format(time.RFC3339))
		weight := int64(1)
		if index%5 >= 3 {
			weight = -1
		}
		out = append(out, zset.Change[row.Row]{Row: builder.Row(), Weight: weight})
	}
	return out
}

// A candidate is one encoding under test.
type candidate struct {
	name   string
	encode func(dst []byte, changes zset.Batch[row.Row]) []byte
	decode func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error)
}

// candidates are the encodings the arena compares. Each encode and
// decode pair keeps whatever state it reuses between calls, as the real
// write and read paths do.
func candidates() []candidate {
	var encoder rowblock.Encoder
	var decoder rowblock.Decoder
	var lines rowDecoder

	blocksEncode := func(dst []byte, changes zset.Batch[row.Row]) []byte {
		out, err := rowblock.AppendFile(dst, &encoder, changes)
		if err != nil {
			panic(err)
		}
		return out
	}
	blocksDecode := func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		return rowblock.DecodeFile(&decoder, data, into)
	}
	return []candidate{
		{
			name: "v1-jsonlines",
			encode: func(dst []byte, changes zset.Batch[row.Row]) []byte {
				for _, change := range changes {
					dst = appendRowLine(dst, change.Weight, change.Row)
				}
				return dst
			},
			decode: func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
				return lines.decodeLines(data, 0, into)
			},
		},
		{name: "rowwise", encode: rowwiseEncode, decode: rowwiseDecode},
		{name: "blocks", encode: blocksEncode, decode: blocksDecode},
		{
			name:   "v1+flate1",
			encode: deflated(1, func(dst []byte, changes zset.Batch[row.Row]) []byte { return appendLines(dst, changes) }),
			decode: inflated(func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
				return lines.decodeLines(data, 0, into)
			}),
		},
		{
			name:   "v1+flate6",
			encode: deflated(6, func(dst []byte, changes zset.Batch[row.Row]) []byte { return appendLines(dst, changes) }),
			decode: inflated(func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
				return lines.decodeLines(data, 0, into)
			}),
		},
		{name: "blocks+flate1", encode: deflated(1, blocksEncode), decode: inflated(blocksDecode)},
		{name: "blocks+flate6", encode: deflated(6, blocksEncode), decode: inflated(blocksDecode)},
	}
}

func appendLines(dst []byte, changes zset.Batch[row.Row]) []byte {
	for _, change := range changes {
		dst = appendRowLine(dst, change.Weight, change.Row)
	}
	return dst
}

// rowwiseEncode is the simplest binary candidate: per change a zigzag
// varint weight, then the row's own canonical encoding, length first.
func rowwiseEncode(dst []byte, changes zset.Batch[row.Row]) []byte {
	for _, change := range changes {
		weight := change.Weight
		dst = binary.AppendUvarint(dst, uint64(weight<<1)^uint64(weight>>63))
		text := change.Row.Encoding()
		dst = binary.AppendUvarint(dst, uint64(len(text)))
		dst = append(dst, text...)
	}
	return dst
}

func rowwiseDecode(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	for len(data) > 0 {
		bits, used := binary.Uvarint(data)
		if used <= 0 {
			return into, fmt.Errorf("truncated weight")
		}
		data = data[used:]
		length, used := binary.Uvarint(data)
		if used <= 0 || length > uint64(len(data)-used) {
			return into, fmt.Errorf("truncated row")
		}
		data = data[used:]
		value, err := row.FromEncoding(string(data[:length]))
		if err != nil {
			return into, err
		}
		data = data[length:]
		into = append(into, zset.Change[row.Row]{Row: value, Weight: int64(bits>>1) ^ -int64(bits&1)})
	}
	return into, nil
}

// deflated wraps an encoder in compress/flate at one level.
func deflated(level int, inner func(dst []byte, changes zset.Batch[row.Row]) []byte) func([]byte, zset.Batch[row.Row]) []byte {
	var plain []byte
	return func(dst []byte, changes zset.Batch[row.Row]) []byte {
		plain = inner(plain[:0], changes)
		out := bytes.NewBuffer(dst)
		writer, err := flate.NewWriter(out, level)
		if err != nil {
			panic(err)
		}
		if _, err := writer.Write(plain); err != nil {
			panic(err)
		}
		if err := writer.Close(); err != nil {
			panic(err)
		}
		return out.Bytes()
	}
}

// inflated wraps a decoder in compress/flate.
func inflated(inner func([]byte, zset.Batch[row.Row]) (zset.Batch[row.Row], error)) func([]byte, zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	var plain []byte
	return func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		reader := flate.NewReader(bytes.NewReader(data))
		out := bytes.NewBuffer(plain[:0])
		if _, err := io.Copy(out, reader); err != nil {
			return into, err
		}
		plain = out.Bytes()
		return inner(plain, into)
	}
}

const arenaChanges = 100_000

// TestFormatSizes prints what each candidate costs per change. Sizes are
// exact, so this needs no quiet machine and no benchmark lock.
func TestFormatSizes(t *testing.T) {
	for _, shape := range formatShapes(arenaChanges) {
		base := 0.0
		t.Logf("shape %s, %d changes", shape.name, len(shape.changes))
		for _, each := range candidates() {
			size := len(each.encode(nil, shape.changes))
			perChange := float64(size) / float64(len(shape.changes))
			if each.name == "v1-jsonlines" {
				base = perChange
			}
			t.Logf("  %-14s %10d bytes  %7.2f /change  %5.2fx smaller", each.name, size, perChange, base/perChange)
		}
	}
}

// TestFormatRoundTrip checks every candidate returns exactly what it was
// given, so a size or a time below is a time for the same work.
func TestFormatRoundTrip(t *testing.T) {
	for _, shape := range formatShapes(9_000) {
		for _, each := range candidates() {
			data := each.encode(nil, shape.changes)
			back, err := each.decode(data, nil)
			if err != nil {
				t.Fatalf("%s/%s: decode: %v", shape.name, each.name, err)
			}
			if len(back) != len(shape.changes) {
				t.Fatalf("%s/%s: read back %d changes, wrote %d", shape.name, each.name, len(back), len(shape.changes))
			}
			for index := range back {
				if back[index] != shape.changes[index] {
					t.Fatalf("%s/%s: change %d differs", shape.name, each.name, index)
				}
			}
		}
	}
}

func BenchmarkFormatEncode(b *testing.B) {
	for _, shape := range formatShapes(arenaChanges) {
		for _, each := range candidates() {
			b.Run(shape.name+"/"+each.name, func(b *testing.B) {
				var dst []byte
				b.ReportAllocs()
				for b.Loop() {
					dst = each.encode(dst[:0], shape.changes)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(shape.changes)), "ns/change")
				b.ReportMetric(float64(len(dst))/float64(len(shape.changes)), "bytes/change")
			})
		}
	}
}

func BenchmarkFormatDecode(b *testing.B) {
	for _, shape := range formatShapes(arenaChanges) {
		for _, each := range candidates() {
			data := each.encode(nil, shape.changes)
			b.Run(shape.name+"/"+each.name, func(b *testing.B) {
				var into zset.Batch[row.Row]
				b.ReportAllocs()
				for b.Loop() {
					var err error
					if into, err = each.decode(data, into[:0]); err != nil {
						b.Fatal(err)
					}
					if len(into) != len(shape.changes) {
						b.Fatalf("read back %d changes, wrote %d", len(into), len(shape.changes))
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(shape.changes)), "ns/change")
			})
		}
	}
}
