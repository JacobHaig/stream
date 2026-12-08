package server_test

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// sseHead reads the first messages of /api/events with lastID as
// Last-Event-ID, as "event id" pairs.
func sseHead(t *testing.T, url, lastID string, n int) [][2]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", url+"/api/events", nil)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out [][2]string
	var id string
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(nil, 1<<22)
	for len(out) < n && sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			out = append(out, [2]string{strings.TrimPrefix(line, "event: "), id})
		}
	}
	return out
}

// After a restart the browser reconnects with the old process's
// Last-Event-ID. The sequence restarts at 1, so that id must not be
// replayed from: the server sends a reset. Ids carry the process's
// instance; an id of this process replays without a reset.
func TestSSEResetAfterRestart(t *testing.T) {
	l := newLake(t)
	l.drop(t, 1)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipeline(ingest, schedule.Every(time.Hour)), server.Checkpoints(l.checkpoints),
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

	first := sseHead(t, ts.URL, "1", 2)
	if len(first) < 2 || first[0][0] == "reset" {
		t.Fatalf("replay after id 1 of this process: %v, want messages", first)
	}
	inst, _, ok := strings.Cut(first[0][1], "-")
	if !ok || inst == "" {
		t.Fatalf("message id %q, want <instance>-<seq>", first[0][1])
	}
	if again := sseHead(t, ts.URL, first[0][1], 1); len(again) != 1 || again[0][0] == "reset" {
		t.Errorf("reconnect with id %s of this process: %v, want a replay", first[0][1], again)
	}
	for _, old := range []string{"zz-3", "zz-5000"} {
		if got := sseHead(t, ts.URL, old, 1); len(got) != 1 || got[0][0] != "reset" {
			t.Errorf("reconnect with id %q of another process: %v, want a reset", old, got)
		}
	}
	for _, bad := range []string{"/api/events?after=x", "/api/events?after=1.5"} {
		if code, _ := c.do("GET", bad, nil); code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", bad, code)
		}
	}
	req, _ := http.NewRequestWithContext(t.Context(), "GET", ts.URL+"/api/events", nil)
	req.Header.Set("Last-Event-ID", "x")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Errorf("Last-Event-ID x: %d, want 400", res.StatusCode)
	}
}
