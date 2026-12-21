package editor

import (
	"os"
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

const kafkaQuery = "CREATE STREAMING TABLE events AS SELECT * FROM STREAM read_kafka('testorders', /* keep */ 'orders'"

func TestKafkaOptionValidation(t *testing.T) {
	t.Setenv("STREAM_KAFKA_TESTORDERS_BROKERS", "private.invalid:9093")
	doc := roundTrips(t, kafkaQuery+");")
	source := doc.Nodes[0]
	for _, test := range []struct{ field, value, message string }{
		{"max_records", "1023", "at least 1024"},
		{"max_records", "4294.5", "whole number"},
		{"max_records", "9223372036854775808", "whole number"},
		{"max_bytes", "0", "at least one byte"},
		{"max_bytes", "1.5MiB", "not a size"},
		{"include_headers", "yes", "true or false"},
	} {
		source.Fields[test.field] = test.value
		problems := Validate(t.Context(), doc, Options{}).Errors()
		if len(problems) == 0 || problems[0].Node != source.NodeID || problems[0].Field != test.field || !strings.Contains(problems[0].Message, test.message) {
			t.Errorf("%s = %q: %+v", test.field, test.value, problems)
		}
		source.Fields[test.field] = ""
	}
	for _, headers := range []string{"", "false", "true"} {
		source.Fields["max_records"] = "1024"
		source.Fields["max_bytes"] = "1"
		source.Fields["include_headers"] = headers
		result := Validate(t.Context(), doc, Options{})
		if failures := result.Errors(); len(failures) > 0 {
			t.Fatal(failures)
		}
		columns := result.Nodes[source.NodeID].Columns
		want := 6
		if headers == "true" {
			want++
		}
		if len(columns) != want || columns[5].Name != "timestamp" || want == 7 && columns[6].Name != "headers" {
			t.Errorf("headers %q: %+v", headers, columns)
		}
	}
}

func TestKafkaOptionRoundTrip(t *testing.T) {
	project := Project{Root: t.TempDir()}
	saved, err := project.Save(roundTrips(t, kafkaQuery+");"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ records, bytes, headers, options string }{
		{"2048", "8 MiB", "true", ", maxRecordsPerEpoch => 2048, maxBytesPerEpoch => '8 MiB', includeHeaders => true"},
		{"4096", "2k", "false", ", maxRecordsPerEpoch => 4096, maxBytesPerEpoch => '2k', includeHeaders => false"},
		{"", "", "", ""},
	} {
		doc, revision, err := project.Load("shop")
		if err != nil {
			t.Fatal(err)
		}
		source := doc.Nodes[0]
		source.Fields["max_records"] = test.records
		source.Fields["max_bytes"] = test.bytes
		source.Fields["include_headers"] = test.headers
		step, err := doc.StepSQL(source.NodeID)
		if err != nil || !strings.Contains(step, "'orders'"+test.options+")") {
			t.Fatalf("step SQL %q: %v", step, err)
		}
		if _, err := project.Save(doc, revision); err != nil {
			t.Fatal(err)
		}
		want := kafkaQuery + test.options + ");"
		data, err := os.ReadFile(saved.Path)
		if err != nil || string(data) != want {
			t.Fatalf("saved %q, want %q: %v", data, want, err)
		}
		reloaded, _, err := project.Load("shop")
		if err != nil {
			t.Fatal(err)
		}
		generated, err := reloaded.Generate(Compact, nil)
		if err != nil || generated.Text() != want {
			t.Fatalf("reloaded %+v: %v", generated, err)
		}
	}
}

func TestKafkaWrittenOptions(t *testing.T) {
	const sql = kafkaQuery + ", INCLUDEHEADERS => TRUE, maxBytesPerEpoch => /* bytes */ 32, maxRecordsPerEpoch => '2048');"
	doc := roundTrips(t, sql)
	if got := kindsOf(doc); got != "read_kafka streaming_table" {
		t.Fatal(got)
	}
	doc.Nodes[0].Fields["max_bytes"] = "4MiB"
	generated, err := doc.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "32", "'4MiB'", 1) {
		t.Fatalf("edited %+v: %v", generated, err)
	}
	for _, args := range []string{"unknown => true", "includeHeaders => true, includeHeaders => false", "maxBytesPerEpoch => ''", "maxRecordsPerEpoch => 1024 + 1"} {
		if got := kindsOf(roundTrips(t, kafkaQuery+", "+args+");")); got != "sql streaming_table" {
			t.Errorf("%s became %s", args, got)
		}
	}
}
