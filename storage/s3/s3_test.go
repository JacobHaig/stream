package s3_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/storage/storagetest"
)

func TestContractPathStyle(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		return s3test.NewServer(t, s3test.WithPageSize(3)).Bucket(t, "lake")
	})
}

// TestContractWithoutRanges runs the contract against a store that ignores
// the Range header and answers with the whole object, as a proxy can.
func TestContractWithoutRanges(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		return s3test.NewServer(t, s3test.WithoutRanges()).Bucket(t, "lake")
	})
}

func TestContractVirtualHosted(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		srv := s3test.NewServer(t, s3test.WithPageSize(4))
		srv.CreateBucket("lake")
		c, err := s3.New(srv.VirtualHostConfig())
		if err != nil {
			t.Fatal(err)
		}
		return c.Bucket("lake")
	})
}

func TestContractSessionTokenAndRegion(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		srv := s3test.NewServer(t,
			s3test.WithRegion("eu-central-1"),
			s3test.WithCredentials(s3.Credentials{AccessKeyID: "ASIATEMP", SecretAccessKey: "temp/secret+key", SessionToken: "tok/en=="}))
		b, err := storage.Sub(srv.Bucket(t, "lake"), "under/a/prefix")
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

func TestVirtualHostedUsesBucketHost(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.CreateBucket("vhost")
	cfg := srv.VirtualHostConfig()
	var hosts []string
	base := cfg.HTTPClient.Transport
	cfg.HTTPClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.URL.Host)
		return base.RoundTrip(r)
	})
	c, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Bucket("vhost").Put(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 || !strings.HasPrefix(hosts[0], "vhost.s3.test:") {
		t.Errorf("hosts = %q, want vhost.s3.test:<port>", hosts)
	}
	if data, ok := srv.Object("vhost", "k"); !ok || string(data) != "v" {
		t.Errorf("server object = %q, %v", data, ok)
	}
}

// TestOpenRangeSendsOnlyTheRange proves what OpenRange is for: the bytes
// before the range never cross the network.
func TestOpenRangeSendsOnlyTheRange(t *testing.T) {
	srv := s3test.NewServer(t)
	cfg := srv.Config()
	var requested, delivered int64
	lastStatus := 0
	cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(req)
		if resp != nil && req.Method == http.MethodGet {
			requested++
			delivered += resp.ContentLength
			lastStatus = resp.StatusCode
		}
		return resp, err
	})}
	client, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv.CreateBucket("big")
	bucket := client.Bucket("big")
	content := strings.Repeat("abcdefghij", 100_000) // 1 MB
	if err := bucket.Put(t.Context(), "file", strings.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	reader, err := storage.OpenRange(t.Context(), bucket, "file", 900_000, 10)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != content[900_000:900_010] {
		t.Errorf("range = %q, want %q", got, content[900_000:900_010])
	}
	if requested != 1 || delivered != 10 {
		t.Errorf("%d GET requests delivering %d bytes, want 1 request of 10 bytes", requested, delivered)
	}
	if lastStatus != http.StatusPartialContent {
		t.Errorf("the store answered %d, want 206", lastStatus)
	}

	// An offset at the end of the object: S3 answers 416, and that must read
	// as an object that has ended, not as an error.
	atEnd, err := storage.OpenRange(t.Context(), bucket, "file", int64(len(content)), 10)
	if err != nil {
		t.Fatalf("OpenRange at the end of the object: %v", err)
	}
	rest, err := io.ReadAll(atEnd)
	atEnd.Close()
	if err != nil || len(rest) != 0 {
		t.Errorf("read at the end = %q, %v; want no bytes and no error", rest, err)
	}
	if lastStatus != http.StatusRequestedRangeNotSatisfiable {
		t.Errorf("the store answered %d, so the 416 path was not tested", lastStatus)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPagination(t *testing.T) {
	srv := s3test.NewServer(t, s3test.WithPageSize(2))
	b := srv.Bucket(t, "pages")
	var want []string
	for i := range 7 {
		k := fmt.Sprintf("p/%02d", i)
		want = append(want, k)
		if err := b.Put(t.Context(), k, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	before := srv.Requests()
	var got []string
	for info, err := range b.List(t.Context(), "p/") {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, info.Key)
	}
	if !slices.Equal(got, want) {
		t.Errorf("List = %q, want %q", got, want)
	}
	if n := srv.Requests() - before; n != 4 {
		t.Errorf("List used %d requests, want 4 pages", n)
	}
	// Stopping early does not fetch more pages.
	before = srv.Requests()
	for range b.List(t.Context(), "p/") {
		break
	}
	if n := srv.Requests() - before; n != 1 {
		t.Errorf("early stop used %d requests, want 1", n)
	}
}

func TestRetries(t *testing.T) {
	srv := s3test.NewServer(t)
	b := srv.Bucket(t, "r")
	ctx := t.Context()
	srv.InjectFault(s3test.Fault{Status: http.StatusServiceUnavailable, Times: 2})
	srv.InjectFault(s3test.Fault{Status: http.StatusInternalServerError})
	if err := b.Put(ctx, "k", strings.NewReader("v")); err != nil {
		t.Fatalf("Put after 3 transient faults: %v", err)
	}
	srv.InjectFault(s3test.Fault{Status: http.StatusTooManyRequests, Code: "SlowDown", Method: http.MethodGet})
	rc, err := b.Open(ctx, "k")
	if err != nil {
		t.Fatalf("Open after throttling: %v", err)
	}
	rc.Close()

	// Retries are bounded.
	srv.InjectFault(s3test.Fault{Status: http.StatusInternalServerError, Times: 100})
	_, err = b.Stat(ctx, "k")
	var apiErr *s3.Error
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 500 {
		t.Errorf("Stat with persistent 500: err = %v", err)
	}
	if srv.Requests() > 20 {
		t.Errorf("too many requests: %d", srv.Requests())
	}
}

func TestNoRetryOnClientErrors(t *testing.T) {
	srv := s3test.NewServer(t)
	b := srv.Bucket(t, "r")
	srv.InjectFault(s3test.Fault{Status: http.StatusBadRequest, Code: "InvalidArgument"})
	before := srv.Requests()
	err := b.Put(t.Context(), "k", strings.NewReader("v"))
	var apiErr *s3.Error
	if !errors.As(err, &apiErr) || apiErr.Code != "InvalidArgument" {
		t.Fatalf("err = %v, want InvalidArgument", err)
	}
	if n := srv.Requests() - before; n != 1 {
		t.Errorf("client error retried: %d requests", n)
	}
}

func TestPutIfAbsentAmbiguousRetry(t *testing.T) {
	srv := s3test.NewServer(t)
	b := srv.Bucket(t, "amb")
	ctx := t.Context()
	// The first PUT is applied, but the client sees a 500 and retries; the
	// retry gets 412. The client must recognise its own write.
	srv.InjectFault(s3test.Fault{Method: http.MethodPut, Status: http.StatusInternalServerError, AfterApply: true})
	if err := b.PutIfAbsent(ctx, "log/1", strings.NewReader("mine")); err != nil {
		t.Fatalf("PutIfAbsent with lost response: %v", err)
	}
	// Same situation, but another writer's object is there: ErrExists.
	if err := b.Put(ctx, "log/2", strings.NewReader("theirs")); err != nil {
		t.Fatal(err)
	}
	srv.InjectFault(s3test.Fault{Method: http.MethodPut, Status: http.StatusInternalServerError})
	if err := b.PutIfAbsent(ctx, "log/2", strings.NewReader("mine")); !errors.Is(err, storage.ErrExists) {
		t.Fatalf("PutIfAbsent on other writer's key: err = %v, want ErrExists", err)
	}
}

func TestErrors(t *testing.T) {
	srv := s3test.NewServer(t)
	ctx := t.Context()
	b := srv.Bucket(t, "exists")

	_, err := b.Open(ctx, "missing")
	var apiErr *s3.Error
	if !errors.Is(err, storage.ErrNotExist) || !errors.As(err, &apiErr) || apiErr.Code != "NoSuchKey" || apiErr.RequestID == "" {
		t.Errorf("Open missing: %v", err)
	}

	noBucket := srv.Client(t).Bucket("nobucket")
	_, err = noBucket.Open(ctx, "k")
	if errors.Is(err, storage.ErrNotExist) || !errors.As(err, &apiErr) || apiErr.Code != "NoSuchBucket" {
		t.Errorf("Open in missing bucket: err = %v, want NoSuchBucket that is not ErrNotExist", err)
	}
	for _, err := range noBucket.List(ctx, "") {
		if !errors.As(err, &apiErr) || apiErr.Code != "NoSuchBucket" {
			t.Errorf("List missing bucket: %v", err)
		}
	}

	cfg := srv.Config()
	cfg.Credentials.SecretAccessKey = "wrong"
	bad, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = bad.Bucket("exists").Put(ctx, "k", strings.NewReader("v"))
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 403 || apiErr.Code != "SignatureDoesNotMatch" {
		t.Errorf("wrong secret: %v", err)
	}
	cfg = srv.Config()
	cfg.Region = "mars-1"
	wrongRegion, _ := s3.New(cfg)
	if _, err := wrongRegion.Bucket("exists").Stat(ctx, "k"); err == nil {
		t.Error("wrong region accepted")
	}
	if keys := srv.Keys("exists"); len(keys) != 0 {
		t.Errorf("rejected requests wrote %q", keys)
	}
}

func TestCancelDuringBackoff(t *testing.T) {
	srv := s3test.NewServer(t)
	cfg := srv.Config()
	cfg.RetryBaseDelay = time.Hour
	cfg.RetryMaxDelay = time.Hour
	srv.CreateBucket("b")
	c, _ := s3.New(cfg)
	srv.InjectFault(s3test.Fault{Status: http.StatusServiceUnavailable})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Bucket("b").Stat(ctx, "k")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want DeadlineExceeded", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("backoff ignored cancellation")
	}
}

func TestStreamingOpen(t *testing.T) {
	srv := s3test.NewServer(t)
	b := srv.Bucket(t, "s")
	data := strings.Repeat("0123456789", 100_000)
	if err := b.Put(t.Context(), "big", strings.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	rc, err := b.Open(t.Context(), "big")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	head := make([]byte, 10)
	if _, err := io.ReadFull(rc, head); err != nil || string(head) != "0123456789" {
		t.Fatalf("read head = %q, %v", head, err)
	}
	info, err := b.Stat(t.Context(), "big")
	if err != nil || info.Size != int64(len(data)) || info.ETag == "" {
		t.Errorf("Stat = %+v, %v", info, err)
	}
}

func TestOpenURL(t *testing.T) {
	srv := s3test.NewServer(t, s3test.WithRegion("ap-south-1"))
	srv.SetEnv(t)
	ctx := t.Context()
	u := srv.URL("lake", "tables/orders")
	b, err := storage.Open(ctx, u)
	if err != nil {
		t.Fatalf("Open(%q): %v", u, err)
	}
	if err := b.Put(ctx, "_log/1.json", strings.NewReader("{}")); err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.Object("lake", "tables/orders/_log/1.json"); !ok {
		t.Errorf("object not under the URL prefix; keys: %q", srv.Keys("lake"))
	}
	root, err := storage.Open(ctx, srv.URL("lake", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat(ctx, "tables/orders/_log/1.json"); err != nil {
		t.Errorf("bucket-root URL: %v", err)
	}

	for raw, want := range map[string]string{
		"s3:///prefix":                         "no bucket",
		"s3://b/p?bogus=1":                     "unknown URL parameter",
		"s3://b/p?path_style=maybe":            "path_style",
		"s3://user:pass@b/p":                   "credentials in URLs",
		"s3://b/p?endpoint=ftp://x":            "scheme must be http or https",
		"s3://b/p?endpoint=http://h/with/path": "no path",
	} {
		if _, err := storage.Open(ctx, raw); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Open(%q) = %v, want error mentioning %q", raw, err, want)
		}
	}
}

func TestNewCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	if _, err := s3.New(s3.Config{}); err == nil || !strings.Contains(err.Error(), "no credentials") {
		t.Errorf("New without credentials: %v", err)
	}
	if _, err := s3.New(s3.Config{Anonymous: true}); err != nil {
		t.Errorf("anonymous: %v", err)
	}
	if _, err := s3.New(s3.Config{Credentials: s3.Credentials{AccessKeyID: "x"}}); err == nil {
		t.Error("key without secret accepted")
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "envkey")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "sa-east-1")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	t.Setenv("AWS_ENDPOINT_URL", "")
	c, err := s3.New(s3.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if c.Region() != "sa-east-1" || c.Endpoint() != "https://s3.sa-east-1.amazonaws.com" {
		t.Errorf("region %q endpoint %q", c.Region(), c.Endpoint())
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", "minio.local:9000")
	c, _ = s3.New(s3.Config{})
	if c.Endpoint() != "https://minio.local:9000" {
		t.Errorf("endpoint from env = %q", c.Endpoint())
	}
}

func TestEnvCredentialsEndToEnd(t *testing.T) {
	srv := s3test.NewServer(t, s3test.WithCredentials(s3.Credentials{AccessKeyID: "ENVKEY", SecretAccessKey: "envsecret", SessionToken: "envtoken"}))
	srv.SetEnv(t)
	srv.CreateBucket("b")
	c, err := s3.New(s3.Config{Endpoint: srv.Endpoint, PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Bucket("b").Put(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatalf("Put with env credentials and session token: %v", err)
	}
}

// TestPutIfAbsentIdenticalContentRace: A's first PUT fails with a 500 that
// was not applied; before A retries, B stores byte-identical content. A's
// retry gets 412, and A must lose although the content matches.
func TestPutIfAbsentIdenticalContentRace(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.CreateBucket("race")
	ctx := t.Context()
	other := srv.Client(t).Bucket("race")

	cfg := srv.Config()
	puts := 0
	cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(r)
		if r.Method == http.MethodPut {
			puts++
			if puts == 1 {
				if err := other.PutIfAbsent(r.Context(), "log/1", strings.NewReader("same bytes")); err != nil {
					t.Errorf("writer B: %v", err)
				}
			}
		}
		return resp, err
	})}
	c, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv.InjectFault(s3test.Fault{Method: http.MethodPut, Status: http.StatusInternalServerError})
	err = c.Bucket("race").PutIfAbsent(ctx, "log/1", strings.NewReader("same bytes"))
	if !errors.Is(err, storage.ErrExists) {
		t.Fatalf("writer A: err = %v, want ErrExists (B won)", err)
	}
	if puts != 2 {
		t.Errorf("writer A sent %d PUTs, want 2", puts)
	}
}

func TestStatMissingBucketIsNotExist(t *testing.T) {
	srv := s3test.NewServer(t)
	b := srv.Client(t).Bucket("absent")
	if _, err := b.Stat(t.Context(), "k"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat in missing bucket: %v, want ErrNotExist (HEAD 404 has no body)", err)
	}
	if _, err := b.Open(t.Context(), "k"); errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open in missing bucket matched ErrNotExist: %v", err)
	}
}

// TestOpenerIsolation runs two S3 configurations in one process: each
// opener reaches only its own endpoint with its own credentials, and the
// environment's (wrong) credentials are never used.
func TestOpenerIsolation(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "WRONG")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wrong")
	srvA := s3test.NewServer(t, s3test.WithRegion("eu-west-1"),
		s3test.WithCredentials(s3.Credentials{AccessKeyID: "AKA", SecretAccessKey: "secret-a"}))
	srvB := s3test.NewServer(t, s3test.WithRegion("ap-east-1"),
		s3test.WithCredentials(s3.Credentials{AccessKeyID: "AKB", SecretAccessKey: "secret-b", SessionToken: "tok-b"}))
	srvA.CreateBucket("lake")
	srvB.CreateBucket("lake")
	ctxA := storage.WithOpener(t.Context(), srvA.Opener())
	ctxB := storage.WithOpener(t.Context(), srvB.Opener())

	for _, c := range []struct {
		ctx  context.Context
		body string
	}{{ctxA, "from A"}, {ctxB, "from B"}} {
		b, err := storage.Open(c.ctx, "s3://lake/tables/t")
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put(c.ctx, "x", strings.NewReader(c.body)); err != nil {
			t.Fatalf("Put %q: %v", c.body, err)
		}
	}
	for srv, want := range map[*s3test.Server]string{srvA: "from A", srvB: "from B"} {
		if got, _ := srv.Object("lake", "tables/t/x"); string(got) != want {
			t.Errorf("server holds %q, want %q (cross-talk)", got, want)
		}
	}
	// Without an opener the environment is used, and it is wrong.
	b, err := storage.Open(t.Context(), srvA.URL("lake", "tables/t"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Stat(t.Context(), "x"); err == nil {
		t.Error("default opener used credentials other than the environment's")
	}
	// Other schemes fall back to the default backends.
	m, err := storage.Open(ctxA, "mem://"+t.Name())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put(ctxA, "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Open(ctxA, "s3://lake/p?bogus=1"); err == nil {
		t.Error("opener accepted an unknown URL parameter")
	}
}

// An opener that itself calls storage.Open with the context it was given
// gets the default behaviour instead of recursing.
func TestOpenerDoesNotRecurse(t *testing.T) {
	calls := 0
	var open storage.Opener = func(ctx context.Context, url string) (storage.Bucket, error) {
		calls++
		return storage.Open(ctx, url)
	}
	ctx := storage.WithOpener(t.Context(), open)
	if _, err := storage.Open(ctx, "mem://"+t.Name()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("opener called %d times, want 1", calls)
	}
	if storage.OpenerFrom(storage.WithOpener(ctx, nil)) != nil {
		t.Error("WithOpener(ctx, nil) did not remove the opener")
	}
}
