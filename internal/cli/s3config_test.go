package cli

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// s3Project returns a project whose stream.yaml stores its tables in
// s3://lake/data on srv, with the credentials read from the environment
// variables <env>_KEY and <env>_SECRET, and one input file.
func s3Project(t *testing.T, srv *s3test.Server, env string) string {
	t.Helper()
	srv.CreateBucket("lake")
	t.Setenv(env+"_KEY", srv.Credentials.AccessKeyID)
	t.Setenv(env+"_SECRET", srv.Credentials.SecretAccessKey)
	dir := serveProject(t, `storage: s3://lake/data
s3:
  endpoint: `+srv.Endpoint+`
  region: `+srv.Region+`
  path_style: true
  access_key_id: ${`+env+`_KEY}
  secret_access_key: ${`+env+`_SECRET}
pipelines:
  - name: raw
    sql: pipelines/ingest
  - name: report
    sql: pipelines/analytics/gold.sql
`)
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	return dir
}

// hasPrefix reports whether a key in keys starts with prefix.
func hasPrefix(keys []string, prefix string) bool {
	return slices.ContainsFunc(keys, func(k string) bool { return strings.HasPrefix(k, prefix) })
}

// TestRunConfigS3 runs two projects whose configs point at two S3 servers
// with different credentials, in one process. Each project's tables and
// checkpoints must go to its own server: the credentials come from each
// config, not from process-wide settings.
func TestRunConfigS3(t *testing.T) {
	t.Chdir(t.TempDir())
	a := s3test.NewServer(t, s3test.WithCredentials(s3.Credentials{AccessKeyID: "KEYA", SecretAccessKey: "secret-a"}))
	b := s3test.NewServer(t, s3test.WithCredentials(s3.Credentials{AccessKeyID: "KEYB", SecretAccessKey: "secret-b"}))
	dirA := s3Project(t, a, "LAKE_A")
	dirB := s3Project(t, b, "LAKE_B")
	// Wrong AWS_* settings in the environment must not be used.
	t.Setenv("AWS_ACCESS_KEY_ID", "wrong")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wrong")

	for _, dir := range []string{dirA, dirB} {
		var stdout, stderr bytes.Buffer
		if c := Main(t.Context(), []string{"validate", dir}, &stdout, &stderr); c != 0 {
			t.Fatalf("validate %s: exit %d\n%s\n%s", dir, c, stdout.String(), stderr.String())
		}
		if c := Main(t.Context(), []string{"run", dir, "--once"}, &stdout, &stderr); c != 0 {
			t.Fatalf("run %s: exit %d\n%s\n%s", dir, c, stdout.String(), stderr.String())
		}
		// Now the tables exist on the server: validate reads their schemas.
		stdout.Reset()
		if c := Main(t.Context(), []string{"validate", dir, "--json"}, &stdout, &stderr); c != 0 ||
			!strings.Contains(stdout.String(), `"per_page"`) {
			t.Fatalf("validate %s after run: exit %d\n%s\n%s", dir, c, stdout.String(), stderr.String())
		}
	}
	for name, srv := range map[string]*s3test.Server{"a": a, "b": b} {
		keys := srv.Keys("lake")
		for _, p := range []string{"data/views/", "data/per_page/", "data/_checkpoints/"} {
			if !hasPrefix(keys, p) {
				t.Errorf("server %s has no %s* keys: %v", name, p, keys)
			}
		}
	}
	// Each run wrote to its own server only: the second run did not find
	// the first run's checkpoint, so both servers hold one update.
	if len(a.Keys("lake")) != len(b.Keys("lake")) {
		t.Errorf("servers differ:\na: %v\nb: %v", a.Keys("lake"), b.Keys("lake"))
	}
}

// TestServeConfigS3 serves a project that stores its tables on an S3
// server named only in its config: the engine writes the tables there,
// and the API reads them back from there.
func TestServeConfigS3(t *testing.T) {
	t.Chdir(t.TempDir())
	srv := s3test.NewServer(t, s3test.WithCredentials(s3.Credentials{AccessKeyID: "KEYS", SecretAccessKey: "secret-s"}))
	dir := s3Project(t, srv, "LAKE_S")
	if err := os.WriteFile(filepath.Join(dir, "stream.yaml"), append(must(os.ReadFile(filepath.Join(dir, "stream.yaml"))),
		[]byte("    trigger: { every: 50ms }\nlog: { level: error }\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "wrong")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wrong")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	go func() { code <- Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0"}, stdout, stderr) }()
	urlRE := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+/)`)
	var base string
	waitUntil(t, "the dashboard URL", 10*time.Second, func() bool {
		select {
		case c := <-code:
			t.Fatalf("serve exited with %d\nstdout:\n%s\nstderr:\n%s", c, stdout, stderr)
		default:
		}
		if m := urlRE.FindStringSubmatch(stdout.String()); m != nil {
			base = m[1]
			return true
		}
		return false
	})
	get := func(path string) (int, string) {
		resp, err := http.Get(base + strings.TrimPrefix(path, "/"))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	waitUntil(t, "per_page on the S3 server", 20*time.Second, func() bool {
		return hasPrefix(srv.Keys("lake"), "data/per_page/") && hasPrefix(srv.Keys("lake"), "data/_checkpoints/raw/updates/")
	})
	var body string
	waitUntil(t, "a preview of views from the API", 10*time.Second, func() bool {
		var c int
		c, body = get("/api/tables/raw/views/preview")
		return c == http.StatusOK && strings.Contains(body, `"a"`)
	})
	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("exit %d\nstderr:\n%s", c, stderr)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop")
	}
	if s := stderr.String(); strings.Contains(s, "wrong") || strings.Contains(s, "InvalidAccessKeyId") {
		t.Errorf("something used the AWS_* environment:\n%s", s)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
