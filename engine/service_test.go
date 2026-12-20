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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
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
// table in a real S3 service. The pipeline crashes at each step of its
// second epoch while producers keep writing; after a restart every record
// is in the table once.
func TestServiceKafkaCrashRecovery(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
		t.Run(string(point), func(t *testing.T) {
			tables, ckpt := serviceLake(t)
			client, topic := kafkaTopic(t)
			source, err := kafka.New("events_input", "it", topic)
			if err != nil {
				t.Fatal(err)
			}
			pipeline := FromPlan(&plan.Pipeline{Name: "events", Storage: tables, Tables: []*plan.Table{
				{Name: "events", Kind: plan.StreamingTable, Query: plan.Scan{Source: source}},
			}})
			run := func(opts ...Option) error {
				engine := New(testOpts(ckpt, opts...)...)
				if err := engine.Add(pipeline, Triggered()); err != nil {
					t.Fatal(err)
				}
				return engine.Run(t.Context())
			}
			produceEvents(t, client, topic, 0, 40)
			if err := run(); err != nil {
				t.Fatal(err)
			}
			produceEvents(t, client, topic, 40, 40)
			crash := withHook(func(_ string, reached hookPoint, epoch uint64) error {
				if reached == point && epoch == 2 {
					produceEvents(t, client, topic, 80, 40) // written while the epoch runs
					return permanent(errCrash)
				}
				return nil
			})
			if err := run(crash, Retries(0)); err == nil {
				t.Fatal("the crash run succeeded")
			}
			if err := run(); err != nil {
				t.Fatal(err)
			}
			if got, want := eventsOf(t, loc(tables, "events")), wantEvents(120); !slices.Equal(got, want) {
				t.Errorf("the table has %d events, want %d once each:\n got  %v", len(got), len(want), got)
			}
		})
	}
}
