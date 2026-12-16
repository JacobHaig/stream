package s3_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// TestUsageIsChargedToThePipelineOnTheContext: the store's requests and
// bytes land on the pipeline whose context made them, and work with no
// pipeline is charged to nobody.
func TestUsageIsChargedToThePipelineOnTheContext(t *testing.T) {
	silverBefore, goldBefore := s3.UsageOf("silver"), s3.UsageOf("gold")
	bucket := s3test.NewServer(t).Bucket(t, "lake")
	body := bytes.Repeat([]byte("x"), 4096)

	silver := storage.WithPipeline(context.Background(), "silver")
	if err := bucket.Put(silver, "a.bin", bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	reader, err := bucket.Open(silver, "a.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, reader); err != nil {
		t.Fatal(err)
	}
	reader.Close()

	gold := storage.WithPipeline(context.Background(), "gold")
	if err := bucket.Put(gold, "b.bin", bytes.NewReader(body[:10])); err != nil {
		t.Fatal(err)
	}

	silverUsage := s3.UsageOf("silver").Sub(silverBefore)
	if silverUsage.Requests != 2 {
		t.Errorf("silver requests = %d, want 2 (one put, one get)", silverUsage.Requests)
	}
	if silverUsage.BytesOut != int64(len(body)) {
		t.Errorf("silver bytes out = %d, want %d", silverUsage.BytesOut, len(body))
	}
	if silverUsage.BytesIn != int64(len(body)) {
		t.Errorf("silver bytes in = %d, want %d", silverUsage.BytesIn, len(body))
	}
	goldUsage := s3.UsageOf("gold").Sub(goldBefore)
	if goldUsage.Requests != 1 || goldUsage.BytesOut != 10 {
		t.Errorf("gold usage = %+v, want one put of 10 bytes", goldUsage)
	}
	if other := s3.UsageOf("bronze"); other != (s3.Usage{}) {
		t.Errorf("a pipeline that did nothing has done nothing: %+v", other)
	}
}

// TestUsageWithNoPipelineIsCountedSeparately: a call with no attribution
// is not charged to the pipeline that happened to run before it.
func TestUsageWithNoPipelineIsCountedSeparately(t *testing.T) {
	silverBefore, unclaimedBefore := s3.UsageOf("silver"), s3.UsageOf("")
	bucket := s3test.NewServer(t).Bucket(t, "lake")
	if err := bucket.Put(context.Background(), "loose.bin", bytes.NewReader([]byte("hello"))); err != nil {
		t.Fatal(err)
	}
	if charged := s3.UsageOf("silver").Sub(silverBefore); charged.Requests != 0 {
		t.Errorf("silver was charged %+v for work it did not do", charged)
	}
	if unclaimed := s3.UsageOf("").Sub(unclaimedBefore); unclaimed.Requests != 1 {
		t.Errorf("unclaimed requests = %d, want 1", unclaimed.Requests)
	}
}

// TestUsageSubtracts: the counters only grow, so an epoch's cost is the
// difference between two readings.
func TestUsageSubtracts(t *testing.T) {
	before := s3.Usage{Requests: 10, BytesOut: 100, BytesIn: 1000}
	after := s3.Usage{Requests: 13, BytesOut: 150, BytesIn: 1200}
	want := s3.Usage{Requests: 3, BytesOut: 50, BytesIn: 200}
	if got := after.Sub(before); got != want {
		t.Fatalf("Sub = %+v, want %+v", got, want)
	}
}
