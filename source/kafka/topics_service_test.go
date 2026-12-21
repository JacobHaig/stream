//go:build integration

package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

func serviceSource(t *testing.T, topic string, settings Settings) *source {
	t.Helper()
	input, err := New("events", "it", topic, settings)
	if err != nil {
		t.Fatal(err)
	}
	src := input.(*source)
	t.Cleanup(src.closeIdle)
	return src
}

func readRange(t *testing.T, src *source, from, end []byte) []sent {
	t.Helper()
	batch, err := src.Read(t.Context(), from, end)
	if err != nil {
		t.Fatal(err)
	}
	return rowsOf(t, batch)
}

// Exit after the engine has logged its offsets and fetched the batch,
// before it can commit. Only the test subprocess uses this source.
type crashOnRead struct{ *source }

func (input crashOnRead) Read(ctx context.Context, from, until []byte) (plan.Batch, error) {
	batch, err := input.source.Read(ctx, from, until)
	if err == nil && len(batch.Rows) > 0 {
		os.Exit(42)
	}
	return batch, err
}

func runTransactions(t *testing.T, lake, topic string, crash bool) []sent {
	t.Helper()
	src := serviceSource(t, topic, Settings{MaxBytes: 1})
	var input plan.Source = src
	if crash {
		input = crashOnRead{src}
	}
	pipeline := engine.FromPlan(&plan.Pipeline{Name: "orders", Storage: lake, Tables: []*plan.Table{
		{Name: "raw", Kind: plan.StreamingTable, Query: plan.Scan{Source: input}},
	}})
	runner := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")), engine.Retries(0))
	if err := runner.Add(pipeline, engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Read(t.Context(), plan.TableLocation(lake, "raw"))
	if err != nil {
		t.Fatal(err)
	}
	return rowsOf(t, plan.Batch{Rows: snapshot.Rows})
}

func TestServiceTransactions(t *testing.T) {
	brokers := serviceBrokers(t)
	if lake := os.Getenv("STREAM_TEST_CRASH_LAKE"); lake != "" {
		runTransactions(t, lake, os.Getenv("STREAM_TEST_CRASH_TOPIC"), true)
		t.Fatal("child did not crash")
	}
	client := admin(t, brokers)
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 1)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.TransactionalID(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	begin := func() {
		t.Helper()
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
	}
	finish := func(commit kgo.TransactionEndTry) {
		t.Helper()
		if err := producer.EndTransaction(t.Context(), commit); err != nil {
			t.Fatal(err)
		}
	}

	prefix := produce(t, client, topic, 1, 0, 2)
	begin()
	want := produce(t, producer, topic, 1, 2, 2)
	// Even an ordinary write behind an open transaction must wait.
	want = append(want, produce(t, client, topic, 1, 4, 1)...)
	lake := t.TempDir()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServiceTransactions$")
	child.Env = append(os.Environ(), "STREAM_TEST_CRASH_LAKE="+lake, "STREAM_TEST_CRASH_TOPIC="+topic)
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 42 {
		t.Fatalf("crash: %v, %s", err, output)
	}
	sameRecords(t, "engine recovery while open", runTransactions(t, lake, topic, false), prefix)
	restarted := serviceSource(t, topic, Settings{})
	end := latest(t, restarted, nil)
	if again := latest(t, restarted, end); !bytes.Equal(again, end) {
		t.Fatalf("advanced past open transaction: %s -> %s", end, again)
	}
	want = append(want, produce(t, producer, topic, 1, 5, 1)...)
	finish(kgo.TryCommit)
	begin()
	produce(t, producer, topic, 1, 6, 3)
	finish(kgo.TryAbort)
	begin()
	want = append(want, produce(t, producer, topic, 1, 9, 2)...)
	finish(kgo.TryCommit)
	// EndTransaction can return before the marker reaches the partition.
	deadline := time.Now().Add(20 * time.Second)
	var final []byte
	for {
		final = latest(t, restarted, end)
		saved, err := restarted.decode(final)
		if err != nil {
			t.Fatal(err)
		}
		if saved.Partitions[0].Next > want[len(want)-1].offset+1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("did not consume final commit marker: %s", final)
		}
		time.Sleep(100 * time.Millisecond)
	}
	sameRecords(t, "same producer after abort", readRange(t, restarted, end, final), want)
	sameRecords(t, "replay all", readRange(t, serviceSource(t, topic, Settings{}), nil, final), append(prefix, want...))

	// The engine resumes with single-row epochs, even within a commit.
	sameRecords(t, "committed exactly once", runTransactions(t, lake, topic, false), append(prefix, want...))
}

func TestServiceCompaction(t *testing.T) {
	client := admin(t, serviceBrokers(t))
	topic := uniqueTopic(t)
	createTopic(t, client, topic, 1,
		kmsg.CreateTopicsRequestTopicConfig{Name: "cleanup.policy", Value: kmsg.StringPtr("compact")},
		kmsg.CreateTopicsRequestTopicConfig{Name: "segment.bytes", Value: kmsg.StringPtr("1024")})
	// Roll several segments. A unique first key anchors offset zero.
	var want []sent
	for round := range 6 {
		var records []*kgo.Record
		for index := range 100 {
			key := fmt.Sprintf("key-%d", round)
			if index == 0 {
				key = fmt.Sprintf("anchor-%d", round)
			}
			records = append(records, &kgo.Record{Topic: topic, Key: []byte(key), Value: fmt.Appendf(nil, "%d-%d", round, index)})
		}
		if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
		for _, record := range []*kgo.Record{records[0], records[len(records)-1]} {
			want = append(want, sent{0, record.Offset, textValue(record.Key), textValue(record.Value)})
		}
	}
	tombstone := &kgo.Record{Topic: topic, Key: []byte("gone")}
	if err := client.ProduceSync(t.Context(), tombstone).FirstErr(); err != nil {
		t.Fatal(err)
	}
	want = append(want, sent{0, tombstone.Offset, row.String("gone"), row.Null()})
	// Poll a fresh plan until the cleaner has left a real internal gap.
	deadline := time.Now().Add(90 * time.Second)
	for {
		src := serviceSource(t, topic, Settings{})
		end := latest(t, src, nil)
		got := readRange(t, src, nil, end)
		src.closeIdle()
		if len(got) >= 2 && got[0].offset == 0 && got[1].offset > 1 {
			for _, expected := range want {
				if !slices.Contains(got, expected) {
					t.Fatalf("missing %+v after compaction", expected)
				}
			}
			replay := serviceSource(t, topic, Settings{})
			sameRecords(t, "sparse replay", readRange(t, replay, nil, end), got)
			if next := latest(t, replay, end); !bytes.Equal(next, end) {
				t.Fatalf("reread sparse range: %s -> %s", end, next)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no compaction gap in %d records", len(got))
		}
		time.Sleep(500 * time.Millisecond)
	}
}
