//go:build integration

// These tests run the source against a real Kafka API, such as Redpanda.
// They need the integration build tag and STREAM_KAFKA_TEST_BROKERS, such
// as 127.0.0.1:19092 (plain text, no credentials), which
// scripts/test-services.sh sets. Without it they are skipped. Each test
// makes topics of its own.

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// serviceBrokers returns the brokers and sets up the "it" profile, or skips.
func serviceBrokers(t *testing.T) string {
	t.Helper()
	brokers := os.Getenv("STREAM_KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("STREAM_KAFKA_TEST_BROKERS is not set; scripts/test-services.sh sets it")
	}
	t.Setenv(prefix+"IT_BROKERS", brokers)
	t.Setenv(prefix+"IT_TLS", "false")
	t.Setenv(prefix+"IT_USERNAME", "")
	t.Setenv(prefix+"IT_PASSWORD", "")
	return brokers
}

// admin is a plain client for making topics and producing records.
func admin(t *testing.T, brokers string) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerLinger(0), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func createTopic(t *testing.T, client *kgo.Client, name string, partitions int32, configs ...kmsg.CreateTopicsRequestTopicConfig) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, partitions, 1
	topic.Configs = configs
	req.Topics = append(req.Topics, topic)
	req.TimeoutMillis = 10_000
	resp, err := req.RequestWith(t.Context(), client)
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.Topics[0].ErrorCode; code != 0 {
		t.Fatalf("create topic %s: error code %d", name, code)
	}
	// A new topic needs a moment before every partition has a leader.
	deadline := time.Now().Add(20 * time.Second)
	for {
		meta := kmsg.NewPtrMetadataRequest()
		metaTopic := kmsg.NewMetadataRequestTopic()
		metaTopic.Topic = kmsg.StringPtr(name)
		meta.Topics = append(meta.Topics, metaTopic)
		answer, err := meta.RequestWith(t.Context(), client)
		ready := err == nil && len(answer.Topics) == 1 && answer.Topics[0].ErrorCode == 0 && len(answer.Topics[0].Partitions) == int(partitions)
		if ready {
			for _, part := range answer.Topics[0].Partitions {
				ready = ready && part.ErrorCode == 0 && part.Leader >= 0
			}
		}
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("topic %s has no leaders after 20s: %v", name, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func deleteTopic(t *testing.T, client *kgo.Client, name string) {
	t.Helper()
	req := kmsg.NewPtrDeleteTopicsRequest()
	topic := kmsg.NewDeleteTopicsRequestTopic()
	topic.Topic = kmsg.StringPtr(name)
	req.Topics = append(req.Topics, topic)
	req.TopicNames = append(req.TopicNames, name)
	req.TimeoutMillis = 10_000
	resp, err := req.RequestWith(t.Context(), client)
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.Topics[0].ErrorCode; code != 0 {
		t.Fatalf("delete topic %s: error code %d", name, code)
	}
}

// sent is a record as the source must return it.
type sent struct {
	partition int32
	offset    int64
	key       row.Value
	value     row.Value
}

// produce writes count records, spread over the partitions in turn, and
// returns them with the offsets the broker gave them. Every fifth record is
// a tombstone and every seventh has no key.
func produce(t *testing.T, client *kgo.Client, topic string, partitions int32, first, count int) []sent {
	t.Helper()
	var records []*kgo.Record
	for index := first; index < first+count; index++ {
		record := &kgo.Record{Topic: topic, Partition: int32(index) % partitions,
			Key: fmt.Appendf(nil, "key-%d", index), Value: fmt.Appendf(nil, `{"n":%d}`, index)}
		if index%5 == 4 {
			record.Value = nil
		}
		if index%7 == 6 {
			record.Key = nil
		}
		records = append(records, record)
	}
	results := client.ProduceSync(t.Context(), records...)
	if err := results.FirstErr(); err != nil {
		t.Fatal(err)
	}
	var out []sent
	for _, result := range results {
		out = append(out, sent{result.Record.Partition, result.Record.Offset, textValue(result.Record.Key), textValue(result.Record.Value)})
	}
	return out
}

// rowsOf turns a batch into records, and fails on anything but an insert.
func rowsOf(t *testing.T, batch plan.Batch) []sent {
	t.Helper()
	var out []sent
	for _, change := range batch.Rows {
		if change.Weight != 1 {
			t.Fatalf("weight %d, want 1", change.Weight)
		}
		got := change.Row
		out = append(out, sent{int32(got.Get(1).Int()), got.Get(2).Int(), got.Get(3), got.Get(4)})
	}
	return out
}

func byPosition(one, two sent) int {
	if one.partition != two.partition {
		return int(one.partition - two.partition)
	}
	return int(one.offset - two.offset)
}

func sameRecords(t *testing.T, what string, got, want []sent) {
	t.Helper()
	got, want = slices.Clone(got), slices.Clone(want)
	slices.SortFunc(got, byPosition)
	slices.SortFunc(want, byPosition)
	if !slices.Equal(got, want) {
		t.Fatalf("%s: got %d records, want %d\n got  %v\n want %v", what, len(got), len(want), got, want)
	}
}

func uniqueTopic(t *testing.T) string {
	return fmt.Sprintf("it-%s-%d", t.Name(), time.Now().UnixNano())
}

// TestServiceEpochsAreExactlyOnce reads a topic in epochs, as the engine
// does, with a crash after reading an epoch and before committing it: the
// restarted source reads the same range again, and gets the same records.
// Over all epochs every record is read once.
func TestServiceEpochsAreExactlyOnce(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 3)
	want := produce(t, client, topic, 3, 0, 30)

	input, err := New("events", "it", topic, Settings{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var committed []byte
	var read []sent
	for round := range 3 {
		end, err := input.Latest(ctx, committed)
		if err != nil {
			t.Fatalf("round %d: Latest: %v", round, err)
		}
		batch, err := input.Read(ctx, committed, end)
		if err != nil {
			t.Fatalf("round %d: Read: %v", round, err)
		}
		// The crash: the batch is lost. A restarted source reads the
		// logged range again, even though producers have written since.
		more := produce(t, client, topic, 3, 30+10*round, 10)
		want = append(want, more...)
		restarted, err := New("events", "it", topic, Settings{})
		if err != nil {
			t.Fatal(err)
		}
		again, err := restarted.Read(ctx, committed, end)
		if err != nil {
			t.Fatalf("round %d: replay: %v", round, err)
		}
		sameRecords(t, fmt.Sprintf("round %d: the replay", round), rowsOf(t, again), rowsOf(t, batch))
		read = append(read, rowsOf(t, again)...)
		committed, input = end, restarted
	}
	end, err := input.Latest(ctx, committed)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := input.Read(ctx, committed, end)
	if err != nil {
		t.Fatal(err)
	}
	read = append(read, rowsOf(t, batch)...)
	sameRecords(t, "every epoch together", read, want)
	if again, err := input.Latest(ctx, end); err != nil || string(again) != string(end) {
		t.Errorf("Latest with nothing new = %q, %v; want the same offsets", again, err)
	}
	// A read from the start covers every epoch, as a recomputation does.
	whole, err := input.Read(ctx, nil, end)
	if err != nil {
		t.Fatal(err)
	}
	sameRecords(t, "a read from the start", rowsOf(t, whole), want)
}

// TestServiceEpochLimit: a backlog larger than one epoch is read in several
// epochs, each within the limit, with nothing lost or read twice.
func TestServiceEpochLimit(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 2)
	want := produce(t, client, topic, 2, 0, 3*maxPartitions)
	input, err := New("events", "it", topic, Settings{MaxRecords: maxPartitions})
	if err != nil {
		t.Fatal(err)
	}
	var committed []byte
	var read []sent
	for epochs := 0; ; epochs++ {
		if epochs > 10 {
			t.Fatal("more than 10 epochs for 3 epochs of data")
		}
		end, err := input.Latest(t.Context(), committed)
		if err != nil {
			t.Fatal(err)
		}
		if string(end) == string(committed) {
			break
		}
		batch, err := input.Read(t.Context(), committed, end)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch.Rows) > maxPartitions {
			t.Fatalf("epoch %d has %d rows, more than %d", epochs, len(batch.Rows), maxPartitions)
		}
		read = append(read, rowsOf(t, batch)...)
		committed = end
	}
	sameRecords(t, "all epochs", read, want)
}

// TestServiceReplacedTopic: a topic deleted and made again under the same
// name has a new identity, and the saved offsets must be refused rather
// than read from the new topic.
func TestServiceReplacedTopic(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 1)
	produce(t, client, topic, 1, 0, 5)
	input, err := New("events", "it", topic, Settings{})
	if err != nil {
		t.Fatal(err)
	}
	end, err := input.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	deleteTopic(t, client, topic)
	deadline := time.Now().Add(20 * time.Second)
	for {
		req := kmsg.NewPtrCreateTopicsRequest()
		made := kmsg.NewCreateTopicsRequestTopic()
		made.Topic, made.NumPartitions, made.ReplicationFactor = topic, 1, 1
		req.Topics = append(req.Topics, made)
		resp, err := req.RequestWith(t.Context(), client)
		if err == nil && resp.Topics[0].ErrorCode == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("make the topic again: %v", err)
		}
		time.Sleep(200 * time.Millisecond) // the deletion is still going on
	}
	produce(t, client, topic, 1, 0, 8)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := input.Latest(ctx, end); !errors.Is(err, lostRange) {
		t.Errorf("Latest after the topic was replaced: %v, want the lost-range error", err)
	}
	if batch, err := input.Read(ctx, nil, end); err == nil {
		t.Errorf("Read after the topic was replaced returned %d rows, want an error", len(batch.Rows))
	}
}

// TestServicePreview reads a prefix with the caller's limits.
func TestServicePreview(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 2)
	produce(t, client, topic, 2, 0, 20)
	input, err := New("events", "it", topic, Settings{})
	if err != nil {
		t.Fatal(err)
	}
	sample, err := plan.ReadSample(t.Context(), input, 5, 1<<20)
	if err != nil || len(sample.Batch.Rows) != 5 || !sample.Truncated {
		t.Fatalf("preview = %d rows, truncated %v, %v; want 5 rows, truncated", len(sample.Batch.Rows), sample.Truncated, err)
	}
}

// TestServiceEpochBytes reads a backlog in epochs cut by bytes, with the
// timestamp and headers columns. After each epoch a restarted source
// replays it, as after a crash, while producers keep writing: the replay
// has the same rows, and over all epochs every record is read once.
func TestServiceEpochBytes(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 3)
	before := time.Now().Add(-time.Second)
	var records []*kgo.Record
	for index := range 300 {
		records = append(records, &kgo.Record{Topic: topic, Partition: int32(index % 3), Value: fmt.Appendf(nil, `{"n":%d}`, index),
			Headers: []kgo.RecordHeader{{Key: "n", Value: fmt.Appendf(nil, "%d", index)}}})
	}
	if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	settings := Settings{MaxRecords: maxPartitions, MaxBytes: 500, Headers: true}
	input, err := New("events", "it", topic, settings)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var committed []byte
	for epoch := 0; ; epoch++ {
		if epoch > 100 {
			t.Fatal("more than 100 epochs")
		}
		end, err := input.Latest(t.Context(), committed)
		if err != nil {
			t.Fatal(err)
		}
		if string(end) == string(committed) {
			break
		}
		batch, err := input.Read(t.Context(), committed, end)
		if err != nil {
			t.Fatal(err)
		}
		if epoch < 5 {
			produce(t, client, topic, 3, 1000+epoch, 1) // more input while the epoch runs
		}
		restarted, err := New("events", "it", topic, settings)
		if err != nil {
			t.Fatal(err)
		}
		again, err := restarted.Read(t.Context(), committed, end)
		if err != nil || !slices.Equal(again.Rows, batch.Rows) {
			t.Fatalf("epoch %d: the replay read %d rows, %v; want the same %d", epoch, len(again.Rows), err, len(batch.Rows))
		}
		size := 0
		for _, change := range batch.Rows {
			got := change.Row
			text := func(column int) string {
				if got.Get(column).IsNull() {
					return ""
				}
				return got.Get(column).Str()
			}
			value, headers := text(4), text(6)
			var parsed []struct{ Key, Value string }
			if err := json.Unmarshal([]byte(headers), &parsed); err != nil {
				t.Fatalf("headers %s: %v", headers, err)
			}
			size += len(text(3)) + len(value)
			for _, header := range parsed {
				size += len(header.Key) + len(header.Value)
			}
			// Producers keep writing while the test runs, so a record may
			// be later than the first ones.
			if stamp := got.Get(5).Time(); stamp.Before(before) || stamp.After(time.Now().Add(time.Second)) {
				t.Errorf("record %s has timestamp %v, want one after %v and not in the future", value, stamp, before)
			}
			if seen[fmt.Sprint(got.Get(1), got.Get(2))] {
				t.Fatalf("record %v read twice", got)
			}
			seen[fmt.Sprint(got.Get(1), got.Get(2))] = true
			if !strings.HasPrefix(headers, `[{"key":"n","value":"`) && headers != "[]" {
				t.Errorf("headers = %s", headers)
			}
		}
		// A partition may pass its share by one record, of at most 30
		// bytes here.
		if size > 500+3*30 || len(batch.Rows) == 0 {
			t.Fatalf("epoch %d has %d records of %d bytes, over the bound of 500", epoch, len(batch.Rows), size)
		}
		committed, input = end, restarted
	}
	if len(seen) != 305 {
		t.Errorf("read %d records, want 305", len(seen))
	}
}

// TestServiceReadInPieces: a read of the whole topic, as a recompute does,
// gives in pieces exactly the rows of one Read.
func TestServiceReadInPieces(t *testing.T) {
	brokers := serviceBrokers(t)
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 2)
	want := produce(t, client, topic, 2, 0, 5000)
	input, err := New("events", "it", topic, Settings{MaxRecords: maxPartitions, MaxBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	var committed []byte
	for {
		end, err := input.Latest(t.Context(), committed)
		if err != nil {
			t.Fatal(err)
		}
		if string(end) == string(committed) {
			break
		}
		committed = end
	}
	whole, err := input.Read(t.Context(), nil, committed)
	if err != nil {
		t.Fatal(err)
	}
	sameRecords(t, "one read of the whole topic", rowsOf(t, whole), want)
	chunked := input.(plan.ChunkedSource)
	if inPieces, err := chunked.ReadsInPieces(t.Context(), nil, committed); err != nil || !inPieces {
		t.Fatalf("ReadsInPieces = %v, %v; want true for 5000 records", inPieces, err)
	}
	var joined plan.Batch
	pieces := 0
	err = chunked.ReadChunked(t.Context(), nil, committed, func(piece plan.Batch) error {
		pieces++
		joined.Rows = append(joined.Rows, piece.Rows...)
		return nil
	})
	if err != nil || pieces < 5 || !slices.Equal(joined.Rows, whole.Rows) {
		t.Fatalf("%d pieces, %v; want 5 or more with the rows of one read in order", pieces, err)
	}
}

// TestServiceThroughput measures how fast the source reads a backlog of
// small records, epoch by epoch, as the engine does: Latest, then Read.
// Set STREAM_KAFKA_THROUGHPUT to the record count, such as 1000000, and
// optionally STREAM_KAFKA_THROUGHPUT_PARTITIONS (default 3) and
// STREAM_KAFKA_THROUGHPUT_OPTIONS (maxRecordsPerEpoch=100000,maxBytesPerEpoch=32MiB).
func TestServiceThroughput(t *testing.T) {
	brokers := serviceBrokers(t)
	count, err := strconv.Atoi(os.Getenv("STREAM_KAFKA_THROUGHPUT"))
	if err != nil || count <= 0 {
		t.Skip("set STREAM_KAFKA_THROUGHPUT to a record count to measure throughput")
	}
	partitions := 3
	if text := os.Getenv("STREAM_KAFKA_THROUGHPUT_PARTITIONS"); text != "" {
		if partitions, err = strconv.Atoi(text); err != nil {
			t.Fatal(err)
		}
	}
	options := map[string]string{}
	for _, pair := range strings.Split(os.Getenv("STREAM_KAFKA_THROUGHPUT_OPTIONS"), ",") {
		if key, value, found := strings.Cut(pair, "="); found {
			options[strings.ToLower(key)] = value
		}
	}
	settings, err := ParseOptions(options)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchMaxBytes(1<<20), kgo.MaxBufferedRecords(100_000))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	topic := uniqueTopic(t)
	createTopic(t, admin(t, brokers), topic, int32(partitions))
	started := time.Now()
	var failed atomic.Value
	var waiting sync.WaitGroup
	for index := range count {
		waiting.Add(1)
		// About 60 bytes of key and value: a small JSON event.
		record := &kgo.Record{Topic: topic, Key: fmt.Appendf(nil, "user-%d", index%1000),
			Value: fmt.Appendf(nil, `{"n":%d,"kind":"click","page":"/p/%d"}`, index, index%50)}
		producer.Produce(t.Context(), record, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Store(err)
			}
			waiting.Done()
		})
	}
	waiting.Wait()
	if err, _ := failed.Load().(error); err != nil {
		t.Fatal(err)
	}
	produced := time.Since(started)

	input, err := New("events", "it", topic, settings)
	if err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	var committed []byte
	var planning, reading time.Duration
	read, epochs := 0, 0
	for {
		mark := time.Now()
		end, err := input.Latest(t.Context(), committed)
		if err != nil {
			t.Fatal(err)
		}
		planning += time.Since(mark)
		if string(end) == string(committed) {
			break
		}
		mark = time.Now()
		batch, err := input.Read(t.Context(), committed, end)
		if err != nil {
			t.Fatal(err)
		}
		reading += time.Since(mark)
		read += len(batch.Rows)
		epochs++
		committed = end
	}
	took := time.Since(started)
	if read != count {
		t.Fatalf("read %d records, want %d", read, count)
	}
	t.Logf("produced %d records in %v (%.0f records/s)", count, produced.Round(time.Millisecond), float64(count)/produced.Seconds())
	t.Logf("read %d records over %d partitions in %d epochs (maxRecordsPerEpoch %d, maxBytesPerEpoch %d) in %v: %.0f records/s; Latest %v, Read %v",
		read, partitions, epochs, settings.MaxRecords, settings.MaxBytes, took.Round(time.Millisecond), float64(read)/took.Seconds(),
		planning.Round(time.Millisecond), reading.Round(time.Millisecond))
}
