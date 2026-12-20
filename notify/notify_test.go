package notify

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// receiver is an httptest server that records what it receives.
type receiver struct {
	server   *httptest.Server
	guard    sync.Mutex
	bodies   [][]byte
	headers  []http.Header
	failures atomic.Int32 // answer 503 this many more times
	block    chan struct{}
	arrived  atomic.Int32 // requests that reached the handler
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	got := &receiver{}
	got.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		got.arrived.Add(1)
		if got.block != nil {
			<-got.block
		}
		body, _ := io.ReadAll(request.Body)
		if got.failures.Add(-1) >= 0 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		got.guard.Lock()
		got.bodies = append(got.bodies, body)
		got.headers = append(got.headers, request.Header.Clone())
		got.guard.Unlock()
	}))
	t.Cleanup(got.server.Close)
	return got
}

func (got *receiver) count() int {
	got.guard.Lock()
	defer got.guard.Unlock()
	return len(got.bodies)
}

// results collects the outcomes a Notifier reports.
type results struct {
	guard sync.Mutex
	all   []Result
}

func (collected *results) add(result Result) {
	collected.guard.Lock()
	collected.all = append(collected.all, result)
	collected.guard.Unlock()
}

func (collected *results) list() []Result {
	collected.guard.Lock()
	defer collected.guard.Unlock()
	return append([]Result(nil), collected.all...)
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestDeliversSignedJSON: a notice that matches a rule reaches its target
// as the documented JSON, signed with the target's secret; a notice that
// matches no rule, or another pipeline, goes nowhere.
func TestDeliversSignedJSON(t *testing.T) {
	got := newReceiver(t)
	collected := &results{}
	notifier, err := New("shop", []Target{{Name: "ops", URL: got.server.URL, Secret: "s3cret"}},
		[]Rule{{Events: []string{UpdateFailed}, Pipelines: []string{"orders"}, Targets: []string{"ops"}}}, OnResult(collected.add))
	if err != nil {
		t.Fatal(err)
	}
	sent := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	notifier.Send(Notice{Event: UpdateFailed, Level: "error", Pipeline: "orders", Message: "update 4 failed", UpdateID: 4,
		ErrorKind: "source", Time: sent})
	notifier.Send(Notice{Event: UpdateFailed, Pipeline: "other", Message: "not for ops"})
	notifier.Send(Notice{Event: SettingsChanged, Pipeline: "orders", Message: "no rule"})
	if err := notifier.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got.count() != 1 {
		t.Fatalf("%d deliveries, want 1", got.count())
	}
	var payload Payload
	if err := json.Unmarshal(got.bodies[0], &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Version != PayloadVersion || payload.Service != "shop" || payload.Event != UpdateFailed ||
		payload.Pipeline != "orders" || payload.UpdateID != 4 || payload.ErrorKind != "source" || !payload.Time.Equal(sent) || payload.Delivery == "" {
		t.Fatalf("payload %+v", payload)
	}
	header := got.headers[0]
	if header.Get("X-Stream-Event") != UpdateFailed || header.Get("X-Stream-Delivery") != payload.Delivery {
		t.Fatalf("headers %v", header)
	}
	if want := Sign("s3cret", header.Get("X-Stream-Timestamp"), got.bodies[0]); header.Get("X-Stream-Signature") != want {
		t.Fatalf("signature %q, want %q", header.Get("X-Stream-Signature"), want)
	}
	if outcomes := collected.list(); len(outcomes) != 1 || outcomes[0].Outcome != Delivered || outcomes[0].Attempts != 1 {
		t.Fatalf("results %+v", outcomes)
	}
}

// TestRetriesThenFails: a 5xx answer is tried again; a target that keeps
// failing ends as one failed result after its retries.
func TestRetriesThenFails(t *testing.T) {
	got := newReceiver(t)
	got.failures.Store(2)
	collected := &results{}
	notifier, err := New("shop", []Target{{Name: "ops", URL: got.server.URL, Retries: 3, Backoff: time.Millisecond}},
		[]Rule{{Events: []string{BudgetHeld}, Targets: []string{"ops"}}}, OnResult(collected.add))
	if err != nil {
		t.Fatal(err)
	}
	notifier.Send(Notice{Event: BudgetHeld, Pipeline: "orders", Message: "held"})
	waitUntil(t, "the delivery", func() bool { return len(collected.list()) == 1 })
	if result := collected.list()[0]; result.Outcome != Delivered || result.Attempts != 3 {
		t.Fatalf("result %+v, want delivered on the third attempt", result)
	}

	got.failures.Store(100)
	notifier.Send(Notice{Event: BudgetHeld, Pipeline: "orders", Message: "held again"})
	waitUntil(t, "the failure", func() bool { return len(collected.list()) == 2 })
	result := collected.list()[1]
	if result.Outcome != Failed || result.Attempts != 4 || !strings.Contains(result.Err.Error(), "503") {
		t.Fatalf("result %+v, want failed after 4 attempts", result)
	}
	if err := notifier.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestAFullQueueDropsAndNeverBlocks: Send returns at once even when the
// target hangs; what does not fit in the queue is dropped and reported.
func TestAFullQueueDropsAndNeverBlocks(t *testing.T) {
	got := newReceiver(t)
	got.block = make(chan struct{})
	collected := &results{}
	notifier, err := New("shop", []Target{{Name: "slow", URL: got.server.URL, Retries: 0, Timeout: time.Minute}},
		[]Rule{{Events: []string{UpdateFailed}, Targets: []string{"slow"}}}, OnResult(collected.add), QueueSize(2))
	if err != nil {
		t.Fatal(err)
	}
	notifier.Send(Notice{Event: UpdateFailed, Pipeline: "orders", Message: "failed"})
	waitUntil(t, "the first delivery to hang", func() bool { return got.arrived.Load() == 1 })
	started := time.Now()
	for range 9 {
		notifier.Send(Notice{Event: UpdateFailed, Pipeline: "orders", Message: "failed"})
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Send blocked for %s", elapsed)
	}
	// One is in flight, two wait, the rest are dropped.
	waitUntil(t, "the drops", func() bool { return len(collected.list()) == 7 })
	for _, result := range collected.list() {
		if result.Outcome != Dropped {
			t.Fatalf("result %+v, want dropped", result)
		}
	}
	close(got.block)
	if err := notifier.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got.count() != 3 {
		t.Fatalf("%d delivered, want 3", got.count())
	}
}

// TestCloseGivesUp: Close waits for the queue only until its context ends.
func TestCloseGivesUp(t *testing.T) {
	got := newReceiver(t)
	got.block = make(chan struct{})
	defer close(got.block)
	notifier, err := New("shop", []Target{{Name: "slow", URL: got.server.URL, Timeout: time.Minute}},
		[]Rule{{Events: []string{UpdateFailed}, Targets: []string{"slow"}}})
	if err != nil {
		t.Fatal(err)
	}
	notifier.Send(Notice{Event: UpdateFailed, Message: "one"})
	notifier.Send(Notice{Event: UpdateFailed, Message: "two"})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := notifier.Close(ctx); err == nil {
		t.Fatal("Close returned nil while a delivery hung")
	}
	notifier.Send(Notice{Event: UpdateFailed, Message: "after close"}) // must not panic
}

// TestSlackFormat: the slack format sends one line of text.
func TestSlackFormat(t *testing.T) {
	got := newReceiver(t)
	notifier, err := New("shop", []Target{{Name: "chat", URL: got.server.URL, Format: FormatSlack}},
		[]Rule{{Events: []string{FreshnessBreach}, Targets: []string{"chat"}}})
	if err != nil {
		t.Fatal(err)
	}
	notifier.Send(Notice{Event: FreshnessBreach, Pipeline: "orders", Table: "daily", Message: "table daily is in breach"})
	if err := notifier.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	var body map[string]string
	if err := json.Unmarshal(got.bodies[0], &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 1 || body["text"] != "[shop] orders: table daily is in breach" {
		t.Fatalf("slack body %v", body)
	}
}

func TestNewRefusesBadTargetsAndRules(t *testing.T) {
	for _, test := range []struct {
		targets []Target
		rules   []Rule
		want    string
	}{
		{[]Target{{Name: "ops", URL: "ftp://x"}}, nil, "http:// or https://"},
		{[]Target{{Name: "ops", URL: "http://x", Format: "email"}}, nil, `format "email"`},
		{[]Target{{Name: "ops", URL: "http://x"}, {Name: "ops", URL: "http://y"}}, nil, "defined twice"},
		{[]Target{{Name: "ops", URL: "http://x"}}, []Rule{{Events: []string{"on_fire"}, Targets: []string{"ops"}}}, `unknown event "on_fire"`},
		{[]Target{{Name: "ops", URL: "http://x"}}, []Rule{{Events: []string{UpdateFailed}, Targets: []string{"pager"}}}, `unknown target "pager"`},
	} {
		if _, err := New("shop", test.targets, test.rules); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("New(%+v, %+v) = %v, want %q", test.targets, test.rules, err, test.want)
		}
	}
	var none *Notifier
	none.Send(Notice{Event: UpdateFailed}) // a nil Notifier sends nothing
}
