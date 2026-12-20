package kafka

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// uniform is a fake topic whose record at each offset has a value of size
// bytes. A fetch returns up to ten records.
func uniform(size int) func(partition int32, offset int64) []byte {
	return func(partition int32, offset int64) []byte {
		var batch []kmsg.Record
		for step := range int64(10) {
			value := fmt.Sprintf("%d/%d/", partition, offset+step)
			value += strings.Repeat("x", size-len(value))
			batch = append(batch, kmsg.Record{Value: []byte(value)})
		}
		return records(offset, batch...)
	}
}

func TestShares(t *testing.T) {
	for _, test := range []struct {
		available []int64
		limit     int64
		want      []int64
	}{
		{[]int64{0, 0}, 10, []int64{0, 0}},
		{[]int64{5, 0, 5}, 10, []int64{5, 0, 5}},
		{[]int64{100, 1}, 10, []int64{9, 1}},
		{[]int64{100, 100, 1}, 10, []int64{4, 5, 1}},
		{[]int64{3, 3, 3}, 4, []int64{1, 1, 2}},
	} {
		if got := shares(test.available, test.limit); !slices.Equal(got, test.want) {
			t.Errorf("shares(%v, %d) = %v, want %v", test.available, test.limit, got, test.want)
		}
	}
	// The shares never pass a partition's records or the limit, use all of
	// the limit that the partitions can, and give every partition with
	// records at least one when the limit is at least the partition count.
	random := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		available := make([]int64, 1+random.IntN(40))
		var total int64
		for index := range available {
			if random.IntN(3) > 0 {
				available[index] = random.Int64N(500)
			}
			total += available[index]
		}
		limit := int64(len(available)) + random.Int64N(2000)
		given := shares(available, limit)
		var sum int64
		for index, count := range given {
			if count > available[index] || available[index] > 0 && count == 0 {
				t.Fatalf("shares(%v, %d) = %v", available, limit, given)
			}
			sum += count
		}
		if sum != min(total, limit) {
			t.Fatalf("shares(%v, %d) = %v: sum %d, want %d", available, limit, given, sum, min(total, limit))
		}
	}
}

func TestParseOptions(t *testing.T) {
	for _, test := range []struct {
		options map[string]string
		want    Settings
		fails   string
	}{
		{nil, Settings{DefaultMaxRecords, DefaultMaxBytes, false}, ""},
		{map[string]string{"maxrecordsperepoch": "5000", "maxbytesperepoch": "8MiB", "includeheaders": "TRUE"}, Settings{5000, 8 << 20, true}, ""},
		{map[string]string{"includeheaders": "false"}, Settings{DefaultMaxRecords, DefaultMaxBytes, false}, ""},
		{map[string]string{"maxrecordsperepoch": "1023"}, Settings{}, "at least 1024"},
		{map[string]string{"maxrecordsperepoch": "0"}, Settings{}, "at least 1024"},
		{map[string]string{"maxrecordsperepoch": "many"}, Settings{}, "whole number"},
		{map[string]string{"maxbytesperepoch": "0"}, Settings{}, "at least one byte"},
		{map[string]string{"maxbytesperepoch": "big"}, Settings{}, "not a size"},
		{map[string]string{"includeheaders": "yes"}, Settings{}, "true or false"},
		{map[string]string{"maxoffsetspertrigger": "10"}, Settings{}, "unknown read_kafka option maxoffsetspertrigger"},
	} {
		got, err := ParseOptions(test.options)
		if test.fails != "" {
			if err == nil || !strings.Contains(err.Error(), test.fails) {
				t.Errorf("ParseOptions(%v) = %v, %v; want an error with %q", test.options, got, err, test.fails)
			}
			continue
		}
		if err != nil || got != test.want {
			t.Errorf("ParseOptions(%v) = %v, %v; want %v", test.options, got, err, test.want)
		}
	}
}

// readAll reads the topic epoch by epoch, as the engine does, and checks
// each epoch against the bounds. A restarted source replays each epoch,
// as after a crash, and must read the same records.
func readAll(t *testing.T, fake broker, settings Settings, record int64) []zset.Change[row.Row] {
	t.Helper()
	src := fake.sourceWith(t, settings)
	var committed []byte
	var read []zset.Change[row.Row]
	for epoch := 0; ; epoch++ {
		if epoch > 1000 {
			t.Fatal("more than 1000 epochs")
		}
		end := latest(t, src, committed)
		if string(end) == string(committed) {
			return read
		}
		batch, err := src.Read(t.Context(), committed, end)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(batch.Rows)) > settings.MaxRecords || int64(len(batch.Rows)-len(fake.parts))*record > settings.MaxBytes {
			t.Fatalf("epoch %d has %d records of %d bytes, over the bounds %+v", epoch, len(batch.Rows), record, settings)
		}
		again, err := fake.sourceWith(t, settings).Read(t.Context(), committed, end)
		if err != nil || !slices.Equal(again.Rows, batch.Rows) {
			t.Fatalf("epoch %d: the replay read %d rows, %v; want the same %d", epoch, len(again.Rows), err, len(batch.Rows))
		}
		read = append(read, batch.Rows...)
		committed = end
	}
}

// inOrder sorts records by partition, then offset.
func inOrder(changes []zset.Change[row.Row]) []zset.Change[row.Row] {
	changes = slices.Clone(changes)
	slices.SortFunc(changes, func(one, two zset.Change[row.Row]) int {
		if order := one.Row.Get(1).Int() - two.Row.Get(1).Int(); order != 0 {
			return int(order)
		}
		return int(one.Row.Get(2).Int() - two.Row.Get(2).Int())
	})
	return changes
}

func TestEpochBytes(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 700}, {5, 30}, {0, 0}}
	fake.fetch = uniform(100)
	whole, err := fake.source(t).Read(t.Context(), nil, latest(t, fake.sourceWith(t, Settings{MaxBytes: 1 << 30}), nil))
	if err != nil || len(whole.Rows) != 725 {
		t.Fatalf("one epoch read %d rows, %v", len(whole.Rows), err)
	}
	for _, settings := range []Settings{
		{MaxRecords: maxPartitions, MaxBytes: 1 << 30},
		{MaxRecords: maxPartitions, MaxBytes: 4000},
		{MaxRecords: maxPartitions, MaxBytes: 1},
		{MaxRecords: maxPartitions, MaxBytes: 2550},
	} {
		got := readAll(t, fake, settings, 100)
		if !slices.Equal(inOrder(got), inOrder(whole.Rows)) {
			t.Fatalf("%+v: the epochs read %d rows, want the %d of one read", settings, len(got), len(whole.Rows))
		}
	}
}

// TestReadAhead: Latest reads an epoch to measure it, and the Read of that
// epoch takes those records instead of fetching them again. One client
// serves every check and read.
func TestReadAhead(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 95}, {0, 47}}
	fake.fetch = uniform(20)
	fake.dials, fake.fetches = &atomic.Int64{}, &atomic.Int64{}
	src := fake.source(t)
	end := latest(t, src, nil)
	measured := fake.fetches.Load()
	if measured == 0 {
		t.Fatal("Latest read nothing to measure the epoch")
	}
	batch, err := src.Read(t.Context(), nil, end)
	if err != nil || len(batch.Rows) != 142 || fake.fetches.Load() != measured {
		t.Fatalf("Read = %d rows, %v, with %d fetches after Latest's %d; want 142 rows and none", len(batch.Rows), err, fake.fetches.Load(), measured)
	}
	for range 5 {
		latest(t, src, end)
		if _, err := src.Read(t.Context(), nil, end); err != nil {
			t.Fatal(err)
		}
	}
	// The seed broker, and the leader for requests and for fetches: one
	// connection each, not one a call.
	if dials := fake.dials.Load(); dials > 3 {
		t.Errorf("%d connections for 6 checks and 6 reads, want one client", dials)
	}
}

func TestIdleClose(t *testing.T) {
	src := fixture().source(t)
	end := latest(t, src, nil)
	src.lock.Lock()
	client, users, held := src.client, src.users, len(src.ahead.runs)
	src.lock.Unlock()
	if client == nil || users != 0 || held == 0 {
		t.Fatalf("after Latest: client %v, %d users, %d runs held", client != nil, users, held)
	}
	src.closeIdle()
	if src.client != nil || src.ahead.runs != nil {
		t.Fatal("an idle client or its records stayed")
	}
	if batch, err := src.Read(t.Context(), nil, end); err != nil || len(batch.Rows) != 3 {
		t.Fatalf("Read after the idle close = %v, %v", batch, err)
	}
}

func TestChunkedRead(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 2500}, {7, 1307}}
	fake.fetch = uniform(50)
	end := latest(t, fake.sourceWith(t, Settings{MaxRecords: 1 << 20, MaxBytes: 1 << 30}), nil)
	whole, err := fake.source(t).Read(t.Context(), nil, end)
	if err != nil || len(whole.Rows) != 3800 {
		t.Fatalf("Read = %d rows, %v", len(whole.Rows), err)
	}
	for _, settings := range []Settings{{MaxRecords: maxPartitions, MaxBytes: 1 << 30}, {MaxRecords: 1 << 20, MaxBytes: 10_000}} {
		src := fake.sourceWith(t, settings)
		inPieces, err := src.ReadsInPieces(t.Context(), nil, end)
		if err != nil || inPieces != (settings.MaxRecords < 3800) {
			t.Errorf("%+v: ReadsInPieces = %v, %v", settings, inPieces, err)
		}
		var joined []zset.Change[row.Row]
		pieces := 0
		err = src.ReadChunked(t.Context(), nil, end, func(piece plan.Batch) error {
			pieces++
			if piece.Schema != schema || int64(len(piece.Rows)) > settings.MaxRecords || int64(len(piece.Rows)-1)*50 >= settings.MaxBytes {
				t.Fatalf("%+v: piece %d has %d rows", settings, pieces, len(piece.Rows))
			}
			joined = append(joined, piece.Rows...)
			return nil
		})
		if err != nil || !slices.Equal(joined, whole.Rows) || pieces < 3 {
			t.Fatalf("%+v: %d pieces of %d rows, %v; want the rows of Read in order", settings, pieces, len(joined), err)
		}
	}
	// An epoch within the bounds is read whole; an empty range is one
	// empty piece with the schema.
	src := fake.source(t)
	first := latest(t, src, nil)
	if inPieces, err := src.ReadsInPieces(t.Context(), nil, first); err != nil || inPieces {
		t.Errorf("an epoch within the bounds reads in pieces: %v, %v", inPieces, err)
	}
	pieces := 0
	if err := src.ReadChunked(t.Context(), first, first, func(piece plan.Batch) error {
		pieces++
		if len(piece.Rows) != 0 || piece.Schema != schema {
			t.Errorf("empty range gave %d rows", len(piece.Rows))
		}
		return nil
	}); err != nil || pieces != 1 {
		t.Errorf("empty range: %d pieces, %v", pieces, err)
	}
}

func TestTimestampAndHeaders(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 2}}
	stamp := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC).UnixMilli()
	headers := []kmsg.Header{{Key: "trace", Value: []byte(`<a&"b">`)}, {Key: "empty"}, {Key: "trace", Value: []byte("2")}}
	batch := makeBatch(0, kmsg.Record{Value: []byte("one"), Headers: headers}, kmsg.Record{Value: []byte("two"), TimestampDelta64: 1500})
	batch.FirstTimestamp = stamp
	fake.fetch = func(int32, int64) []byte { return encodeBatch(batch) }

	plain := fake.source(t)
	rows, err := plain.Read(t.Context(), nil, latest(t, plain, nil))
	if err != nil || len(rows.Rows) != 2 || rows.Schema.Len() != 6 {
		t.Fatalf("Read = %v, %v", rows, err)
	}
	if got := rows.Rows[1].Row.Get(5); got != row.Timestamp(time.UnixMilli(stamp+1500)) {
		t.Errorf("timestamp = %v, want %v", got, time.UnixMilli(stamp+1500).UTC())
	}
	withHeaders := fake.sourceWith(t, Settings{Headers: true})
	if withHeaders.String() == plain.String() || withHeaders.offsetsOf() != plain.offsetsOf() {
		t.Error("the headers column must change the fingerprint and keep the offsets")
	}
	rows, err = withHeaders.Read(t.Context(), nil, latest(t, withHeaders, nil))
	if err != nil || rows.Schema.Len() != 7 || rows.Schema.Columns()[6].Name != "headers" {
		t.Fatalf("Read with headers = %v, %v", rows, err)
	}
	want := `[{"key":"trace","value":"<a&\"b\">"},{"key":"empty","value":null},{"key":"trace","value":"2"}]`
	if got := rows.Rows[0].Row.Get(6).Str(); got != want {
		t.Errorf("headers = %s\nwant      %s", got, want)
	}
	if got := rows.Rows[1].Row.Get(6).Str(); got != "[]" {
		t.Errorf("no headers = %s, want []", got)
	}
	// A header that is not UTF-8 fails the read only when it is read.
	batch = makeBatch(0, kmsg.Record{Value: []byte("one"), Headers: []kmsg.Header{{Key: "bin", Value: []byte{0xff}}}}, kmsg.Record{})
	if _, err := fake.sourceWith(t, Settings{Headers: true}).Latest(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Errorf("a binary header was accepted: %v", err)
	}
	if _, err := fake.source(t).Latest(t.Context(), nil); err != nil {
		t.Errorf("a binary header failed a read without headers: %v", err)
	}
}
