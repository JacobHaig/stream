package main

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestPipelineCompiles builds the pipeline before and after the edit of
// run 3 without a broker: the columns of a Kafka source are known without
// asking Kafka.
func TestPipelineCompiles(t *testing.T) {
	t.Setenv("STREAM_KAFKA_DEMO_BROKERS", "kafka.invalid:9092")
	t.Setenv("STREAM_KAFKA_DEMO_TLS", "false")
	edited := withChannel(pipelineSQL)
	if edited == pipelineSQL {
		t.Fatal("the edit of run 3 changed nothing")
	}
	for _, sql := range []string{pipelineSQL, edited} {
		program, err := newPipeline(t.TempDir(), "orders", sql).Compile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range tables {
			if program.Table(name) == nil {
				t.Errorf("the pipeline has no table %s", name)
			}
		}
	}
}

// TestServiceRun runs the example against Redpanda. It needs the variables
// that scripts/test-services.sh sets: the brokers, the HTTP proxy and an
// empty topic. Without them it is skipped.
func TestServiceRun(t *testing.T) {
	cfg := config{os.Getenv("STREAM_KAFKA_TEST_BROKERS"), os.Getenv("STREAM_KAFKA_TEST_PROXY"), os.Getenv("STREAM_KAFKA_EXAMPLE_TOPIC")}
	if cfg.brokers == "" || cfg.proxy == "" || cfg.topic == "" {
		t.Skip("STREAM_KAFKA_TEST_BROKERS, STREAM_KAFKA_TEST_PROXY and STREAM_KAFKA_EXAMPLE_TOPIC are not set; scripts/test-services.sh sets them")
	}
	var out bytes.Buffer
	if err := run(t.Context(), &out, cfg, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	text := out.String()
	runs := strings.Split(text, "\n== Run ")
	if len(runs) != 4 {
		t.Fatalf("want three runs:\n%s", text)
	}
	for index, read := range []int{6, 3, 0} {
		if want := fmt.Sprintf("Records read from Kafka: %d\n", read); !strings.Contains(runs[index+1], want) {
			t.Errorf("run %d: want %q in\n%s", index+1, want, runs[index+1])
		}
	}
	want := `
revenue:
  customer=alice orders=3 revenue=260.25
  customer=bob orders=3 revenue=200.25
  customer=carol orders=2 revenue=309.99
  customer=dave orders=1 revenue=45.00
`
	if !strings.HasSuffix(text, want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", text, want)
	}
	for _, line := range []string{"orders      recompute", "order_id=9 customer=bob amount=150.00 channel=web"} {
		if !strings.Contains(runs[3], line) {
			t.Errorf("run 3: want %q in\n%s", line, runs[3])
		}
	}
}
