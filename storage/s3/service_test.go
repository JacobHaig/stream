//go:build integration

// These tests run against a real S3 service, such as MinIO. They need the
// integration build tag and these variables, which scripts/test-services.sh
// sets:
//
//	STREAM_S3_TEST_ENDPOINT  the service, such as http://127.0.0.1:19000
//	STREAM_S3_TEST_BUCKET    a bucket that exists (default stream-test)
//	AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
//
// Without the endpoint they are skipped. Each test writes under a prefix of
// its own, so the bucket does not need to be empty.

package s3_test

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/storage/storagetest"
)

// serviceConfig returns the configuration of the real service, or skips.
func serviceConfig(t *testing.T) (s3.Config, string) {
	t.Helper()
	endpoint := os.Getenv("STREAM_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("STREAM_S3_TEST_ENDPOINT is not set; scripts/test-services.sh sets it")
	}
	bucket := os.Getenv("STREAM_S3_TEST_BUCKET")
	if bucket == "" {
		bucket = "stream-test"
	}
	return s3.Config{Endpoint: endpoint, PathStyle: true, RetryBaseDelay: 10 * time.Millisecond}, bucket
}

// uniquePrefix returns a key prefix that no other run uses.
func uniquePrefix(t *testing.T) string {
	var random [6]byte
	rand.Read(random[:])
	return "it/" + strings.ReplaceAll(t.Name(), "/", "_") + "-" + hex.EncodeToString(random[:])
}

func serviceBucket(t *testing.T, cfg s3.Config, name string) storage.Bucket {
	t.Helper()
	client, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := storage.Sub(client.Bucket(name), uniquePrefix(t))
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// TestServiceContract runs the whole Bucket contract against the service:
// conditional writes, races between writers, ranges, listings and odd keys.
func TestServiceContract(t *testing.T) {
	cfg, name := serviceConfig(t)
	storagetest.Run(t, func(t *testing.T) storage.Bucket { return serviceBucket(t, cfg, name) })
}

// TestServiceURL opens the bucket the way a pipeline does, from an s3://
// URL, with the credentials from the environment.
func TestServiceURL(t *testing.T) {
	cfg, name := serviceConfig(t)
	location := "s3://" + name + "/" + uniquePrefix(t) + "?path_style=true&endpoint=" + cfg.Endpoint
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.PutIfAbsent(t.Context(), "a/b.json", strings.NewReader(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	info, err := bucket.Stat(t.Context(), "a/b.json")
	if err != nil || info.Size != 8 || info.ETag == "" || info.ModTime.IsZero() {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
}

// lostResponse is a transport that sends a request and then reports a
// network error instead of the answer, for the first PUT with
// If-None-Match only. The service has applied the write; the client does
// not know it.
type lostResponse struct {
	lost atomic.Bool
}

func (transport *lostResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && req.Method == http.MethodPut && req.Header.Get("If-None-Match") == "*" &&
		resp.StatusCode == http.StatusOK && transport.lost.CompareAndSwap(false, true) {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, errors.New("connection reset (the test lost the response)")
	}
	return resp, err
}

// TestServicePutIfAbsentAfterALostResponse is the case exactly-once rests
// on: the write of a commit record is applied, its answer is lost, and the
// retry gets 412. The writer must still win, by finding its own token in
// the object's metadata, and a second writer must lose.
func TestServicePutIfAbsentAfterALostResponse(t *testing.T) {
	cfg, name := serviceConfig(t)
	transport := &lostResponse{}
	cfg.HTTPClient = &http.Client{Transport: transport}
	bucket := serviceBucket(t, cfg, name)
	if err := bucket.PutIfAbsent(t.Context(), "commits/1.json", strings.NewReader("first")); err != nil {
		t.Fatalf("the writer whose response was lost: %v, want success", err)
	}
	if !transport.lost.Load() {
		t.Fatal("no response was lost; the test proved nothing")
	}
	if err := bucket.PutIfAbsent(t.Context(), "commits/1.json", strings.NewReader("first")); !errors.Is(err, storage.ErrExists) {
		t.Fatalf("a second writer with the same bytes: %v, want ErrExists", err)
	}
	body, err := bucket.Open(t.Context(), "commits/1.json")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if data, _ := io.ReadAll(body); string(data) != "first" {
		t.Errorf("object = %q", data)
	}
}

// TestServiceOneWinner has many writers race for one key many times. The
// service must let exactly one of them win each time.
func TestServiceOneWinner(t *testing.T) {
	cfg, name := serviceConfig(t)
	bucket := serviceBucket(t, cfg, name)
	for round := range 20 {
		key := fmt.Sprintf("epoch/%03d", round)
		var wins atomic.Int32
		var group sync.WaitGroup
		for writer := range 8 {
			group.Go(func() {
				err := bucket.PutIfAbsent(t.Context(), key, strings.NewReader(fmt.Sprint("writer ", writer)))
				switch {
				case err == nil:
					wins.Add(1)
				case !errors.Is(err, storage.ErrExists):
					t.Errorf("writer %d: %v", writer, err)
				}
			})
		}
		group.Wait()
		if got := wins.Load(); got != 1 {
			t.Fatalf("round %d: %d writers won, want 1", round, got)
		}
	}
}

// TestServiceMissingBucket: a bucket that does not exist is an error, and
// never an empty listing.
func TestServiceMissingBucket(t *testing.T) {
	cfg, _ := serviceConfig(t)
	client, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bucket := client.Bucket(fmt.Sprintf("stream-no-such-bucket-%d", os.Getpid()))
	for _, err := range bucket.List(t.Context(), "") {
		if err == nil || errors.Is(err, storage.ErrNotExist) {
			t.Fatalf("List of a missing bucket: %v, want an error that is not ErrNotExist", err)
		}
		return
	}
	t.Fatal("List of a missing bucket yielded nothing, as if it were empty")
}
