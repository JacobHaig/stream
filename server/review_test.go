package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// A count parameter must be an integer from 1 to its maximum. limit=0 used
// to index list[-1] and panic.
func TestIntParams(t *testing.T) {
	l := newLake(t)
	l.drop(t, 1)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipeline(ingest, schedule.Every(30*time.Millisecond)), server.Checkpoints(l.checkpoints),
		server.NoSignals(), server.Logger(quiet()), server.Token(""))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() { cancel(); <-done }()
	c := &client{t: t, base: ts.URL}
	var list observe.UpdateList
	waitFor(t, "an update", func() bool { c.get("/api/pipelines/ingest/updates", &list); return len(list.Updates) > 0 })

	for _, p := range []string{
		"/api/pipelines/ingest/updates?limit=0",
		"/api/pipelines/ingest/updates?limit=-1",
		"/api/pipelines/ingest/updates?limit=x",
		"/api/pipelines/ingest/updates?limit=501",
		"/api/pipelines/ingest/updates?limit=99999999999999999999",
		"/api/log?limit=0",
		"/api/log?limit=2001",
		"/api/tables/ingest/views/preview?limit=0",
		"/api/tables/ingest/views/preview?limit=1001",
	} {
		code, body := c.do("GET", p, nil)
		if code != http.StatusBadRequest || !strings.Contains(string(body), "must be an integer from 1 to") {
			t.Errorf("GET %s = %d %s, want 400", p, code, body)
		}
	}
	for _, p := range []string{"/api/pipelines/ingest/updates?limit=1", "/api/pipelines/ingest/updates?limit=500", "/api/log?limit=2000"} {
		if code, body := c.do("GET", p, nil); code != http.StatusOK {
			t.Errorf("GET %s = %d %s, want 200", p, code, body)
		}
	}
}

// With a token, a browser still loads the dashboard's files (they hold no
// data), but every /api route and /metrics needs the token, and the Host
// check still applies.
func TestDashboardFilesWithToken(t *testing.T) {
	l := newLake(t)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints), server.Dashboard(), server.Metrics(),
		server.NoSignals(), server.Logger(quiet()), server.Token("s3cret"))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	anon := &client{t: t, base: ts.URL}
	for _, p := range []string{"/", "/js/app.js", "/app.css", "/?token=s3cret", "/pipelines/ingest"} {
		if code, _ := anon.do("GET", p, nil); code != http.StatusOK {
			t.Errorf("browser GET %s = %d, want 200", p, code)
		}
	}
	for _, p := range []string{"/api/info", "/api/pipelines", "/api/events", "/api/nope", "/metrics"} {
		if code, _ := anon.do("GET", p, nil); code != http.StatusUnauthorized {
			t.Errorf("GET %s without the token = %d, want 401", p, code)
		}
	}
	if code, _ := anon.do("GET", "/", map[string]string{"Host": "evil.example"}); code != http.StatusForbidden {
		t.Errorf("GET / with a foreign Host = %d, want 403", code)
	}
}

type failingListener struct{ net.Listener }

func (failingListener) Accept() (net.Conn, error) { return nil, errors.New("accept failed") }

// When the HTTP server stops with an error, Run stops the service and
// returns the error. It used to wait for ctx and hang.
func TestRunReturnsWhenHTTPFails(t *testing.T) {
	l := newLake(t)
	ingest, _ := l.pipelines()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints), server.Listener(failingListener{ln}),
		server.NoSignals(), server.Logger(quiet()), server.Token(""))
	done := make(chan error, 1)
	go func() { done <- srv.Run(t.Context()) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "accept failed") {
			t.Fatalf("Run = %v, want the accept error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return 5s after the HTTP server failed")
	}
}

// /readyz says only "ready" or "not ready"; the reason is in /api/info,
// behind the token.
func TestReadyzHidesReason(t *testing.T) {
	l := newLake(t)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints),
		server.NoSignals(), server.Logger(quiet()), server.Token("s3cret"))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	anon := &client{t: t, base: ts.URL}
	// The service is not running, so the server is not ready.
	if code, body := anon.do("GET", "/readyz", nil); code != http.StatusServiceUnavailable || string(body) != "not ready\n" {
		t.Errorf("readyz = %d %q, want 503 \"not ready\\n\"", code, body)
	}
	c := &client{t: t, base: ts.URL, token: "s3cret"}
	var info observe.ServerInfo
	c.get("/api/info", &info)
	if info.Ready || info.NotReady == "" {
		t.Errorf("info = %+v, want not ready with a reason", info)
	}
	b, _ := json.Marshal(info)
	if !strings.Contains(string(b), `"not_ready":`) {
		t.Errorf("info JSON has no not_ready: %s", b)
	}
}

// The UI files are revalidated on every load (no-cache) with a content
// ETag, so a new binary's files replace the cached ones; API answers are
// never cached.
func TestCacheHeaders(t *testing.T) {
	l := newLake(t)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints), server.Dashboard(), server.Metrics(),
		server.NoSignals(), server.Logger(quiet()), server.Token(""))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	get := func(path, etag string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest("GET", ts.URL+path, nil)
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res
	}
	tags := map[string]string{}
	for _, p := range []string{"/", "/js/app.js", "/app.css", "/pipelines/ingest"} {
		res := get(p, "")
		tag := res.Header.Get("ETag")
		if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-cache" || !strings.HasPrefix(tag, `"`) {
			t.Errorf("GET %s = %d, Cache-Control %q, ETag %q", p, res.StatusCode, res.Header.Get("Cache-Control"), tag)
			continue
		}
		tags[p] = tag
		if res := get(p, tag); res.StatusCode != http.StatusNotModified {
			t.Errorf("GET %s with its ETag = %d, want 304", p, res.StatusCode)
		}
		if res := get(p, `"other"`); res.StatusCode != http.StatusOK {
			t.Errorf("GET %s with another ETag = %d, want 200", p, res.StatusCode)
		}
	}
	if tags["/"] != tags["/pipelines/ingest"] || tags["/"] == tags["/js/app.js"] {
		t.Errorf("client routes must share index.html's ETag, and files differ: %v", tags)
	}
	for _, p := range []string{"/api/info", "/api/pipelines", "/api/nope", "/metrics", "/healthz", "/readyz"} {
		if cc := get(p, "").Header.Get("Cache-Control"); cc != "no-store" {
			t.Errorf("GET %s: Cache-Control %q, want no-store", p, cc)
		}
	}
}
