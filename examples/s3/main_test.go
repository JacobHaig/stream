package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// TestRun runs the S3 example against a fake S3 server and checks a few lines
// of its output. The e2e tests check every table in detail.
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
	if err := run(t.Context(), cfg, &out); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		"analytics  completed",
		"+ order_id=106 customer_id=3 amount=150",
		"+ region=us revenue=230",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no line %q:\n%s", want, out.String())
		}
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
	for _, tt := range tests {
		got, err := rootURL(tt.cfg)
		if err != nil || got != tt.want {
			t.Errorf("rootURL(%+v) = %q, %v; want %q", tt.cfg, got, err, tt.want)
		}
	}
	if _, err := rootURL(config{}); err == nil {
		t.Error("rootURL without a bucket: want an error")
	}
}
