package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// TestRun runs the example against a fake S3 server in the test process.
func TestRun(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.SetEnv(t) // credentials for the fake server, in AWS_* variables
	srv.CreateBucket("demo")

	cfg := config{
		bucket:    "demo",
		prefix:    "stream-example/test",
		endpoint:  srv.Endpoint,
		region:    srv.Region,
		pathStyle: true,
	}
	var out bytes.Buffer
	if err := run(t.Context(), &out, cfg); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
What the second run changed in spend_per_customer:
  - customer_id=2 spent=80
  + customer_id=2 spent=100
  + customer_id=3 spent=150
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
	if len(srv.Keys("demo")) == 0 {
		t.Error("the fake S3 bucket is empty")
	}
}

// TestRootURL checks the URL built from the flags.
func TestRootURL(t *testing.T) {
	tests := []struct {
		cfg  config
		want string
	}{
		{config{bucket: "b", prefix: "p"}, "s3://b/p"},
		{config{bucket: "b", prefix: "p", region: "eu-west-1"}, "s3://b/p?region=eu-west-1"},
		{
			config{bucket: "b", prefix: "p/q", endpoint: "http://localhost:9000", pathStyle: true},
			"s3://b/p/q?endpoint=http%3A%2F%2Flocalhost%3A9000&path_style=true",
		},
	}
	for _, testCase := range tests {
		got, err := rootURL(testCase.cfg)
		if err != nil || got != testCase.want {
			t.Errorf("rootURL(%+v) = %q, %v; want %q", testCase.cfg, got, err, testCase.want)
		}
	}
	if _, err := rootURL(config{}); err == nil {
		t.Error("rootURL without a bucket: want an error")
	}
}
