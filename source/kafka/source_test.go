package kafka

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func fixture() broker {
	return broker{cluster: "private-cluster", topicID: [16]byte{42}, parts: []position{{3, 5}, {8, 9}}, fetch: func(partition int32, offset int64) []byte {
		if partition == 0 && offset == 3 {
			return records(3, kmsg.Record{Value: []byte("abc")})
		}
		if partition == 0 && (offset == 4 || offset == 5) {
			return records(4, kmsg.Record{Key: []byte("key")}, kmsg.Record{Value: []byte("future")})
		}
		return records(offset, kmsg.Record{Key: []byte{}, Value: []byte{}})
	}}
}

func latest(t *testing.T, src plan.Source, from []byte) []byte {
	t.Helper()
	end, err := src.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	return end
}

// epochStart is the record timestamp the fake broker gives every record.
var epochStart = row.Timestamp(time.UnixMilli(0))

func TestReplay(t *testing.T) {
	ctx := t.Context()
	fake := fixture()
	src := fake.source(t)
	end := latest(t, src, nil)
	if len(end) == 0 || bytes.Contains(end, []byte("private")) || !bytes.Equal(end, latest(t, src, end)) {
		t.Fatalf("wrong checkpoint %q", end)
	}
	want := zset.Insert(
		row.Make(row.String("events"), row.Int(0), row.Int(3), row.Null(), row.String("abc"), epochStart),
		row.Make(row.String("events"), row.Int(0), row.Int(4), row.String("key"), row.Null(), epochStart),
		row.Make(row.String("events"), row.Int(1), row.Int(8), row.String(""), row.String(""), epochStart))
	check := func(input plan.Source) {
		t.Helper()
		batch, err := input.Read(ctx, nil, end)
		if err != nil || batch.Schema != schema || !slices.Equal(batch.Rows, want) {
			t.Fatalf("read = %v, %v", batch, err)
		}
	}
	check(src)
	fake.parts = []position{{3, 6}, {8, 9}, {12, 13}}
	restarted := fake.source(t)
	check(restarted)
	next := latest(t, restarted, end)
	delta, err := restarted.Read(ctx, end, next)
	if err != nil || len(delta.Rows) != 2 || delta.Rows[0].Row.Get(2) != row.Int(5) || delta.Rows[0].Row.Get(4) != row.String("future") || delta.Rows[1].Row.Get(2) != row.Int(12) {
		t.Fatalf("resume = %v, %v", delta, err)
	}
}

func TestSample(t *testing.T) {
	src := fixture().source(t)
	for _, test := range []struct {
		limit     int
		budget    int64
		rows      int
		size      int64
		truncated bool
	}{
		{1, 10, 1, 3, true}, {3, 2, 0, 0, true}, {3, 5, 1, 3, true}, {5, 10, 3, 6, false}, {0, 10, 0, 0, true},
	} {
		sample, err := plan.ReadSample(t.Context(), src, test.limit, test.budget)
		if err != nil || len(sample.Batch.Rows) != test.rows || sample.Truncated != test.truncated || sample.Bytes != test.size {
			t.Fatalf("%+v got %+v, %v", test, sample, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake := fixture()
	fake.fetch = func(int32, int64) []byte { cancel(); return nil }
	if _, err := plan.ReadSample(ctx, fake.source(t), 1, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel = %v", err)
	}
}

func TestRejectLostRanges(t *testing.T) {
	end := latest(t, fixture().source(t), nil)
	for _, change := range []func(*broker){
		func(fake *broker) { fake.cluster = "another" },
		func(fake *broker) { fake.topicID[0]++ },
		func(fake *broker) { fake.parts[0] = position{6, 7} },
		func(fake *broker) { fake.parts[1].Next-- },
		func(fake *broker) { fake.parts = fake.parts[:1] },
	} {
		fake := fixture()
		change(&fake)
		src := fake.source(t)
		if _, err := src.Latest(t.Context(), end); !errors.Is(err, lostRange) {
			t.Fatalf("resume = %v", err)
		}
		if batch, err := src.Read(t.Context(), nil, end); err == nil || len(batch.Rows) != 0 {
			t.Fatalf("unsafe replay = %v, %v", batch, err)
		}
	}
}

func TestRejectBadData(t *testing.T) {
	fake := fixture()
	end := latest(t, fake.source(t), nil)
	for _, bad := range [][]byte{nil, records(5, kmsg.Record{}), records(4, kmsg.Record{Value: []byte{0xff}}), records(4, kmsg.Record{Value: make([]byte, recordBytes+1)})} {
		fake.fetch = func(_ int32, offset int64) []byte {
			if offset == 3 {
				return records(3, kmsg.Record{})
			}
			return bad
		}
		if batch, err := fake.source(t).Read(t.Context(), nil, end); err == nil || len(batch.Rows) != 0 {
			t.Fatal("partial range accepted")
		}
	}
}

func TestIdentity(t *testing.T) {
	src := fixture().source(t)
	if src.Name() != "input" || src.Kind() != "kafka" || src.Path() != "unit/events" {
		t.Fatal("unexpected description")
	}
	t.Setenv(prefix+"UNIT_TLS", "true")
	t.Setenv(prefix+"UNIT_USERNAME", "private-user")
	t.Setenv(prefix+"UNIT_PASSWORD", "private-password")
	other, err := New("input", "unit", "events", Settings{})
	if err != nil || other.(*source).String() != src.String() || strings.Contains(src.String(), "private") {
		t.Fatal("fingerprint includes connection details")
	}
	for _, topic := range []string{"", "..", "__consumer_offsets", "bad/topic", "host:9092", strings.Repeat("a", 250)} {
		if _, err := New("name", "unit", topic, Settings{}); err == nil {
			t.Fatal("invalid topic")
		}
	}
	if _, err := src.Latest(t.Context(), []byte("{}")); !errors.Is(err, invalidOffset) {
		t.Fatal("invalid offset accepted")
	}
	src.opts = append(src.opts, kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("private-password at private.invalid")
	}), kgo.RequestRetries(0))
	if _, err := src.Latest(t.Context(), nil); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("failed dial leaked connection details or was ignored")
	}
}

func TestEpochLimits(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{11, 11}, {2, 2}}
	if end := latest(t, fake.source(t), nil); end != nil {
		t.Fatal("empty input advanced offsets")
	}
	// A hot partition takes what the quiet one leaves of the bound.
	fake.parts = []position{{11, 11 + 2*maxPartitions}, {2, 3}}
	src := fake.sourceWith(t, Settings{MaxRecords: maxPartitions})
	first := latest(t, src, nil)
	saved, err := src.decode(first)
	if err != nil || !slices.Equal(saved.Partitions, []position{{11, 11 + maxPartitions - 1}, {2, 3}}) {
		t.Fatalf("first range = %v, %v", saved, err)
	}
	second := latest(t, src, first)
	saved, err = src.decode(second)
	if err != nil || !slices.Equal(saved.Partitions, []position{{11, 11 + 2*maxPartitions - 1}, {2, 3}}) {
		t.Fatalf("second range = %v, %v", saved, err)
	}
	third := latest(t, src, second)
	saved, err = src.decode(third)
	if err != nil || !slices.Equal(saved.Partitions, fake.parts) {
		t.Fatalf("third range = %v, %v", saved, err)
	}
	if _, err := src.Read(t.Context(), second, first); !errors.Is(err, invalidOffset) {
		t.Fatal("reversed range accepted")
	}
	if _, err := src.decode(bytes.Replace(first, []byte(`"First":11,`), nil, 1)); !errors.Is(err, invalidOffset) {
		t.Fatal("missing start accepted")
	}
}

func TestFetchBoundaries(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 3}}
	bad := compressedRecord(1)
	bad[len(bad)-1] ^= 1
	end := latest(t, fake.source(t), nil)
	fake.fetch = func(int32, int64) []byte { return append(records(0, kmsg.Record{}), bad...) }
	src := fake.source(t)
	if _, err := src.Latest(t.Context(), nil); err == nil {
		t.Fatal("measuring the epoch accepted a corrupt second batch")
	}
	sample, err := plan.ReadSample(t.Context(), src, 1, 10)
	if err != nil || !sample.Truncated || len(sample.Batch.Rows) != 1 {
		t.Fatalf("preview decoded past budget: %v, %v", sample, err)
	}
	if _, err := src.Read(t.Context(), nil, end); err == nil {
		t.Fatal("corrupt second batch accepted")
	}
	fake.fetch = func(_ int32, offset int64) []byte {
		if offset == 0 {
			pair := append(records(0, kmsg.Record{}), compressedRecord(1)...)
			return append(pair, records(2, kmsg.Record{})[:25]...)
		}
		return records(2, kmsg.Record{})
	}
	batch, err := fake.source(t).Read(t.Context(), nil, end)
	if err != nil || len(batch.Rows) != 3 || batch.Rows[1].Row.Get(4) != row.String("zipped") {
		t.Fatalf("failed to retry partial batch: %v, %v", batch, err)
	}
}

func TestSparseEpochs(t *testing.T) {
	fake := fixture()
	fake.parts = []position{{0, 2050}}
	// First a completely compacted batch, then a gap across the epoch
	// boundary, then two surviving records split by the byte limit.
	empty := makeBatch(0)
	empty.LastOffsetDelta = 1023
	tail := makeBatch(2049, kmsg.Record{Key: []byte("second")})
	fake.fetch = func(_ int32, next int64) []byte {
		switch {
		case next < 1024:
			return encodeBatch(empty)
		case next <= 2048:
			return append(records(2048, kmsg.Record{Key: []byte("first"), Value: []byte{}}), encodeBatch(tail)...)
		default:
			return encodeBatch(tail)
		}
	}
	settings := Settings{MaxRecords: 1024, MaxBytes: 1}
	src := fake.sourceWith(t, settings)
	var from []byte
	for index, expected := range []struct {
		next int64
		rows int
	}{{1024, 0}, {2048, 0}, {2049, 1}, {2050, 1}} {
		end := latest(t, src, from)
		saved, err := src.decode(end)
		if err != nil || saved.Partitions[0].Next != expected.next {
			t.Fatalf("epoch %d: %s, %v", index, end, err)
		}
		batch, err := fake.source(t).Read(t.Context(), from, end)
		if err != nil || len(batch.Rows) != expected.rows {
			t.Fatalf("epoch %d: %v, %v", index, batch, err)
		}
		from = end
	}
	sample, err := plan.ReadSample(t.Context(), fake.source(t), 10, 100)
	if err != nil || sample.Truncated || len(sample.Batch.Rows) != 2 {
		t.Fatalf("sparse preview: %+v, %v", sample, err)
	}
	first, second := sample.Batch.Rows[0].Row, sample.Batch.Rows[1].Row
	if first.Get(2) != row.Int(2048) || first.Get(4) != row.String("") || second.Get(2) != row.Int(2049) || second.Get(4) != row.Null() {
		t.Fatalf("sparse rows: %v, %v", first, second)
	}
	// Compaction after planning must not silently change the replay.
	fake.fetch = func(int32, int64) []byte { return encodeBatch(tail) }
	if _, err := fake.source(t).Read(t.Context(), nil, from); !errors.Is(err, lostRange) {
		t.Fatalf("missing planned row: %v", err)
	}
	if _, err := src.decode(bytes.Replace(from, []byte(`"Version":2`), []byte(`"Version":1`), 1)); !errors.Is(err, invalidOffset) {
		t.Fatalf("old offset: %v", err)
	}
}

// The broker can list several aborts by one producer out of order.
// Each abort marker ends just its own transaction.
func TestAbortMarkers(t *testing.T) {
	data := kmsg.FetchResponseTopicPartition{AbortedTransactions: []kmsg.FetchResponseTopicPartitionAbortedTransaction{
		{ProducerID: 7, FirstOffset: 4}, {ProducerID: 7, FirstOffset: 0},
	}}
	for offset := range int64(6) {
		batch := makeBatch(offset, kmsg.Record{Value: []byte("data")})
		if offset%2 == 1 {
			key := []byte{0, 0, 0, 0}
			if offset == 3 {
				key[3] = 1
			}
			batch = makeBatch(offset, kmsg.Record{Key: key})
			batch.Attributes = 0x20 // control
		}
		batch.ProducerID = 7
		batch.Attributes |= 0x10 // transactional
		data.RecordBatches = append(data.RecordBatches, encodeBatch(batch)...)
	}
	var visible []int64
	var next int64
	for batch, err := range decodeBatches(data, 0, nil) {
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range batch.records {
			visible = append(visible, record.Offset)
		}
		next = batch.next
	}
	if next != 6 || !slices.Equal(visible, []int64{2}) {
		t.Fatalf("visible %v, next %d", visible, next)
	}
}
