package editor

import (
	"strings"
	"testing"
)

func TestKafkaDraftOffline(t *testing.T) {
	t.Setenv("STREAM_KAFKA_TESTORDERS_BROKERS", "private.invalid:9093")
	t.Setenv("STREAM_KAFKA_TESTORDERS_USERNAME", "private-user")
	t.Setenv("STREAM_KAFKA_TESTORDERS_PASSWORD", "private-pass")
	const sql = "CREATE OR REFRESH STREAMING TABLE events AS SELECT * FROM STREAM read_kafka('testorders', /* keep */ 'orders');"
	doc, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatal(err)
	}
	doc.Nodes[0].Fields["topic"] = "changed"
	generated, err := doc.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "'orders'", "'changed'", 1) {
		t.Fatalf("editing Kafka topic: %+v %v", generated, err)
	}
	program, err := CompileDraft(t.Context(), doc, Options{})
	if err != nil || program.Table("events") == nil {
		t.Fatalf("offline compile: %v", err)
	}
	doc.Nodes[0].Fields["topic"] = "bad topic"
	if _, err := CompileDraft(t.Context(), doc, Options{}); err == nil || !strings.Contains(err.Error(), "topic") || strings.Contains(err.Error(), "private") {
		t.Fatalf("topic validation: %v", err)
	}
}
