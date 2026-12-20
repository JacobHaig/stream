//go:build integration

// These tests run the engine against real services: tables and checkpoints
// in an S3 service (MinIO), and input from a Kafka API (Redpanda). They
// repeat the crash cases that the fake-backed tests cover. They need the
// integration build tag and the variables that scripts/test-services.sh
// sets (see storage/s3/service_test.go and source/kafka/service_test.go).
// A test whose service is not set is skipped.

package engine

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/kafka"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/table"
)

// serviceLake returns s3:// URLs for tables and checkpoints under a prefix
// no other run uses, or skips.
func serviceLake(t *testing.T) (tables, checkpoints string) {
	t.Helper()
	endpoint := os.Getenv("STREAM_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("STREAM_S3_TEST_ENDPOINT is not set; scripts/test-services.sh sets it")
	}
	bucket := cmp.Or(os.Getenv("STREAM_S3_TEST_BUCKET"), "stream-test")
	var random [6]byte
	rand.Read(random[:])
	prefix := "engine/" + strings.ReplaceAll(t.Name(), "/", "_") + "-" + hex.EncodeToString(random[:])
	query := "?path_style=true&endpoint=" + url.QueryEscape(endpoint)
	return "s3://" + bucket + "/" + prefix + "/tables" + query, "s3://" + bucket + "/" + prefix + "/ckpt" + query
}

// TestServiceS3CrashRecovery is TestCrashRecovery with the tables and the
// checkpoints in a real S3 service: the sales pipeline crashes at each step
// of epoch 2, a fresh engine restarts it, and the tables must equal one
// clean run.
func TestServiceS3CrashRecovery(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState, hookAfterCommit} {
		t.Run(string(point), func(t *testing.T) {
			tables, ckpt := serviceLake(t)
			inputs := newSalesInputs()
			customers := customerBatch()
			inputs.customers.Insert(customers...)
			var orders []Order
			push := func(first int64) {
				batch := orderBatch(first, 25)
				orders = append(orders, batch...)
				inputs.orders.Insert(batch...)
			}
			run := func(opts ...Option) (*Engine, error) {
				engine := New(testOpts(ckpt, opts...)...)
				if err := engine.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
					t.Fatal(err)
				}
				return engine, engine.Run(t.Context())
			}
			push(0)
			if _, err := run(); err != nil {
				t.Fatal(err)
			}
			push(25)
			crash := withHook(func(_ string, reached hookPoint, epoch uint64) error {
				if reached == point && epoch == 2 {
					return permanent(errCrash)
				}
				return nil
			})
			if _, err := run(crash, Retries(0)); err == nil {
				t.Fatal("the crash run succeeded")
			}
			push(50)
			engine, err := run()
			if err != nil {
				t.Fatal(err)
			}
			checkSales(t, tables, orders, customers)
			if status := statusOf(t, engine, "sales"); status.LastEpoch != 3 {
				t.Errorf("last epoch %d, want 3", status.LastEpoch)
			}
		})
	}
}

// lostCommit is a transport that sends every request to the service, and
// loses the answer to the first write of one commit record: the service
// has stored it, and the engine does not know.
type lostCommit struct {
	suffix string
	lost   atomic.Bool
}

func (transport *lostCommit) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, transport.suffix) &&
		resp.StatusCode == http.StatusOK && transport.lost.CompareAndSwap(false, true) {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, errors.New("connection reset (the test lost the response)")
	}
	return resp, err
}

// TestServiceS3LostCommitResponse is TestS3Checkpoints on a real service:
// the answer to the commit record's write is lost after the write was
// applied. The epoch must count once, and a fresh engine must find nothing
// to do.
func TestServiceS3LostCommitResponse(t *testing.T) {
	tables, ckpt := serviceLake(t)
	transport := &lostCommit{suffix: "/sales/" + epochKey(commitsDir, 1, ".json")}
	open := Opener(s3.Opener(s3.Config{HTTPClient: &http.Client{Transport: transport}, RetryBaseDelay: time.Millisecond}))
	inputs := newSalesInputs()
	customers := customerBatch()
	inputs.customers.Insert(customers...)
	orders := orderBatch(0, 30)
	inputs.orders.Insert(orders...)
	engine := New(testOpts(ckpt, open)...)
	if err := engine.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !transport.lost.Load() {
		t.Fatal("no answer was lost; the test proved nothing")
	}
	checkSales(t, tables, orders, customers)
	if status := statusOf(t, engine, "sales"); status.LastEpoch != 1 {
		t.Errorf("status %+v, want epoch 1", status)
	}
	again := New(testOpts(ckpt)...)
	if err := again.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := again.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkSales(t, tables, orders, customers)
	if status := statusOf(t, again, "sales"); status.LastEpoch != 1 || status.Epochs != 0 {
		t.Errorf("status %+v, want epoch 1 and no new epochs", status)
	}
}

// kafkaTopic makes a topic of three partitions on the Kafka service named
// by STREAM_KAFKA_TEST_BROKERS, sets up the "it" profile, and returns a
// producer, or skips.
func kafkaTopic(t *testing.T) (*kgo.Client, string) {
	t.Helper()
	brokers := os.Getenv("STREAM_KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("STREAM_KAFKA_TEST_BROKERS is not set; scripts/test-services.sh sets it")
	}
	t.Setenv("STREAM_KAFKA_IT_BROKERS", brokers)
	t.Setenv("STREAM_KAFKA_IT_TLS", "false")
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.RecordPartitioner(kgo.RoundRobinPartitioner()), kgo.ProducerLinger(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	topic := fmt.Sprintf("engine-%d", time.Now().UnixNano())
	req := kmsg.NewPtrCreateTopicsRequest()
	made := kmsg.NewCreateTopicsRequestTopic()
	made.Topic, made.NumPartitions, made.ReplicationFactor = topic, 3, 1
	req.Topics = append(req.Topics, made)
	req.TimeoutMillis = 10_000
	resp, err := req.RequestWith(t.Context(), client)
	if err != nil || resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	return client, topic
}

// produceEvents writes the events numbered first to first+count-1.
func produceEvents(t *testing.T, client *kgo.Client, topic string, first, count int) {
	t.Helper()
	var records []*kgo.Record
	for number := first; number < first+count; number++ {
		records = append(records, &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, "event-%d", number)})
	}
	if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// eventsOf reads the events table and returns its values, failing on a
// record that is in it twice.
func eventsOf(t *testing.T, location string) []string {
	t.Helper()
	snapshot, err := table.Read(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	var values []string
	for _, change := range snapshot.Rows {
		if change.Weight != 1 {
			t.Errorf("row %v has weight %d, want 1", change.Row, change.Weight)
		}
		values = append(values, change.Row.Get(4).Str())
	}
	slices.Sort(values)
	return values
}

func wantEvents(count int) []string {
	var values []string
	for number := range count {
		values = append(values, fmt.Sprintf("event-%d", number))
	}
	slices.Sort(values)
	return values
}

// TestServiceKafkaCrashRecovery reads a real Kafka topic into a streaming
// table in a real S3 service. The pipeline crashes at each step of an
// epoch while producers keep writing; after a restart every record is in
// the table once. With small epochs, each run reads its backlog in several
// epochs cut by bytes, and the crash comes in the second epoch of its run.
// A full refresh then reads the whole topic again.
func TestServiceKafkaCrashRecovery(t *testing.T) {
	for _, sizing := range []struct {
		name     string
		settings kafka.Settings
		crashAt  uint64 // the epoch of the crash run that crashes, from 0
	}{
		{"default", kafka.Settings{}, 0},
		{"small-epochs", kafka.Settings{MaxRecords: 1024, MaxBytes: 64}, 1},
	} {
		for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
			t.Run(sizing.name+"/"+string(point), func(t *testing.T) {
				tables, ckpt := serviceLake(t)
				client, topic := kafkaTopic(t)
				source, err := kafka.New("events_input", "it", topic, sizing.settings)
				if err != nil {
					t.Fatal(err)
				}
				pipeline := FromPlan(&plan.Pipeline{Name: "events", Storage: tables, Tables: []*plan.Table{
					{Name: "events", Kind: plan.StreamingTable, Query: plan.Scan{Source: source}},
				}})
				run := func(opts []Option, pipeOpts ...PipelineOption) error {
					engine := New(testOpts(ckpt, opts...)...)
					if err := engine.Add(pipeline, Triggered(), pipeOpts...); err != nil {
						t.Fatal(err)
					}
					return engine.Run(t.Context())
				}
				produceEvents(t, client, topic, 0, 40)
				if err := run(nil); err != nil {
					t.Fatal(err)
				}
				produceEvents(t, client, topic, 40, 40)
				var first uint64
				crashed := false
				crash := withHook(func(_ string, reached hookPoint, epoch uint64) error {
					if first == 0 {
						first = epoch
					}
					if reached == point && epoch == first+sizing.crashAt && !crashed {
						crashed = true
						produceEvents(t, client, topic, 80, 40) // written while the epoch runs
						return permanent(errCrash)
					}
					return nil
				})
				if err := run([]Option{crash, Retries(0)}); err == nil || !crashed {
					t.Fatalf("the crash run: %v, crashed %v", err, crashed)
				}
				if err := run(nil); err != nil {
					t.Fatal(err)
				}
				if got, want := eventsOf(t, loc(tables, "events")), wantEvents(120); !slices.Equal(got, want) {
					t.Errorf("the table has %d events, want %d once each:\n got  %v", len(got), len(want), got)
				}
				if err := run(nil, FullRefresh()); err != nil {
					t.Fatal(err)
				}
				if got, want := eventsOf(t, loc(tables, "events")), wantEvents(120); !slices.Equal(got, want) {
					t.Errorf("after a full refresh the table has %d events, want %d once each", len(got), len(want))
				}
			})
		}
	}
}

// piecesOf wraps a source and counts the pieces the engine reads.
type piecesOf struct {
	plan.Source
	pieces *atomic.Int64
}

func (counted piecesOf) ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error) {
	return counted.Source.(plan.ChunkedSource).ReadsInPieces(ctx, from, upto)
}

func (counted piecesOf) ReadChunked(ctx context.Context, from, upto []byte, each func(plan.Batch) error) error {
	return counted.Source.(plan.ChunkedSource).ReadChunked(ctx, from, upto, func(piece plan.Batch) error {
		counted.pieces.Add(1)
		return each(piece)
	})
}

// TestServiceKafkaRecomputeInPieces: a table added to a pipeline reads the
// topic from its start. That range holds more records than an epoch may,
// so the engine reads it in pieces, and the table counts every record once.
func TestServiceKafkaRecomputeInPieces(t *testing.T) {
	lake, ckpt := serviceLake(t)
	client, topic := kafkaTopic(t)
	source, err := kafka.New("events_input", "it", topic, kafka.Settings{MaxRecords: 1024})
	if err != nil {
		t.Fatal(err)
	}
	counted := piecesOf{source, &atomic.Int64{}}
	events := &plan.Table{Name: "events", Kind: plan.StreamingTable, Query: plan.Scan{Source: counted}}
	run := func(tables ...*plan.Table) {
		t.Helper()
		engine := New(testOpts(ckpt)...)
		if err := engine.Add(FromPlan(&plan.Pipeline{Name: "events", Storage: lake, Tables: tables}), Triggered()); err != nil {
			t.Fatal(err)
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	produceEvents(t, client, topic, 0, 3000)
	run(events)
	if pieces := counted.pieces.Load(); pieces != 0 {
		t.Fatalf("epochs within the bound read %d pieces", pieces)
	}
	total := &plan.Table{Name: "total", Kind: plan.MaterializedView, Query: plan.Aggregate{
		Input: plan.Scan{Source: counted},
		Aggs:  []plan.Agg{{Func: plan.AggCount, Name: "records"}},
	}}
	run(events, total)
	if pieces := counted.pieces.Load(); pieces < 3 {
		t.Errorf("the recompute of 3000 records read %d pieces, want 3 or more", pieces)
	}
	snapshot, err := table.Read(t.Context(), loc(lake, "total"))
	if err != nil || len(snapshot.Rows) != 1 || snapshot.Rows[0].Row.Get(0).Int() != 3000 {
		t.Fatalf("total = %v, %v; want 3000 records", snapshot.Rows, err)
	}
	if got, want := eventsOf(t, loc(lake, "events")), wantEvents(3000); !slices.Equal(got, want) {
		t.Errorf("the events table has %d events, want %d once each", len(got), len(want))
	}
}

// TestServiceKafkaThroughput measures the whole path: a backlog of small
// records read from Kafka into a streaming table on local disk, as many
// epochs as the source's bounds make. Set STREAM_KAFKA_THROUGHPUT to the
// record count, such as 1000000, and optionally
// STREAM_KAFKA_THROUGHPUT_OPTIONS to read_kafka options, such as
// maxRecordsPerEpoch=100000,maxBytesPerEpoch=32MiB.
func TestServiceKafkaThroughput(t *testing.T) {
	count, err := strconv.Atoi(os.Getenv("STREAM_KAFKA_THROUGHPUT"))
	if err != nil || count <= 0 {
		t.Skip("set STREAM_KAFKA_THROUGHPUT to a record count to measure throughput")
	}
	client, topic := kafkaTopic(t)
	started := time.Now()
	for first := 0; first < count; first += 100_000 {
		var records []*kgo.Record
		for index := first; index < min(count, first+100_000); index++ {
			records = append(records, &kgo.Record{Topic: topic, Key: fmt.Appendf(nil, "user-%d", index%1000),
				Value: fmt.Appendf(nil, `{"n":%d,"kind":"click","page":"/p/%d"}`, index, index%50)})
		}
		if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("produced %d records in %v", count, time.Since(started).Round(time.Millisecond))
	options := map[string]string{}
	for _, pair := range strings.Split(os.Getenv("STREAM_KAFKA_THROUGHPUT_OPTIONS"), ",") {
		if key, value, found := strings.Cut(pair, "="); found {
			options[strings.ToLower(key)] = value
		}
	}
	settings, err := kafka.ParseOptions(options)
	if err != nil {
		t.Fatal(err)
	}
	source, err := kafka.New("events_input", "it", topic, settings)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	tables, ckpt := dir+"/tables", dir+"/checkpoints"
	pipeline := FromPlan(&plan.Pipeline{Name: "events", Storage: tables, Tables: []*plan.Table{
		{Name: "events", Kind: plan.StreamingTable, Query: plan.Scan{Source: source}},
	}})
	engine := New(testOpts(ckpt)...)
	if err := engine.Add(pipeline, Triggered()); err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	took := time.Since(started)
	history, err := table.Log(t.Context(), loc(tables, "events"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Read(t.Context(), loc(tables, "events"))
	if err != nil || len(snapshot.Rows) != count {
		t.Fatalf("the table has %d rows, %v; want %d", len(snapshot.Rows), err, count)
	}
	t.Logf("engine: %d records into a streaming table in %d versions (maxRecordsPerEpoch %d, maxBytesPerEpoch %d) in %v: %.0f records/s",
		count, len(history), settings.MaxRecords, settings.MaxBytes, took.Round(time.Millisecond), float64(count)/took.Seconds())
}
