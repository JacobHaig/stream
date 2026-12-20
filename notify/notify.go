// Package notify posts what happens to the pipelines of a service to
// webhooks: a failed update, a breached freshness bound, a settings
// change, a pipeline its budget holds, a maintenance window.
//
// Delivery never holds the scheduler up. Send puts a notice on a bounded
// queue per target and returns at once; a worker per target posts it,
// tries again on a network error or a 5xx or 429 answer, and reports the
// outcome (delivered, failed or dropped when the queue is full) to the
// OnResult callback, which the service turns into events and metrics.
//
// The body is JSON (see Payload) or, with the slack format, a Slack
// incoming-webhook message ({"text": "..."}). A target with a secret
// signs each request: X-Stream-Signature is "sha256=" and the hex
// HMAC-SHA256 of the X-Stream-Timestamp header, a ".", and the body.
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The events a rule can name.
const (
	UpdateFailed       = "update_failed"       // an update failed
	FreshnessWarn      = "freshness_warn"      // a table passed its warn_after bound
	FreshnessBreach    = "freshness_breach"    // a table passed its error_after bound
	FreshnessRecovered = "freshness_recovered" // a late table is fresh again
	SettingsChanged    = "settings_changed"    // a pipeline's saved settings changed
	BudgetHeld         = "budget_held"         // a budget limit paused or failed a pipeline
	MaintenanceStarted = "maintenance_started" // a maintenance window began
	MaintenanceEnded   = "maintenance_ended"   // a maintenance window ended
)

// Events are the events a rule can name, in the order the docs list them.
var Events = []string{UpdateFailed, FreshnessWarn, FreshnessBreach, FreshnessRecovered, SettingsChanged, BudgetHeld,
	MaintenanceStarted, MaintenanceEnded}

// The formats of a target's body.
const (
	FormatJSON  = "json"  // Payload
	FormatSlack = "slack" // {"text": "..."} for a Slack incoming webhook
)

// Formats are the body formats a target can use.
var Formats = []string{FormatJSON, FormatSlack}

// The outcomes of a delivery, as Result and the metric report them.
const (
	Delivered = "delivered"
	Failed    = "failed"
	Dropped   = "dropped"
)

// Default values of a Target.
const (
	DefaultTimeout = 5 * time.Second
	DefaultRetries = 3
	DefaultBackoff = time.Second
	DefaultQueue   = 100
)

// PayloadVersion is the version of the JSON body. A change that breaks a
// reader raises it.
const PayloadVersion = 1

// Notice is one thing that happened, for the targets whose rules match it.
type Notice struct {
	// Event is one of Events.
	Event string `json:"event"`
	// Level is info, warn or error.
	Level string `json:"level"`
	// Pipeline is the pipeline it happened to; empty for a pool.
	Pipeline string `json:"pipeline,omitempty"`
	// Pool is the compute pool of a maintenance window of a pool.
	Pool string `json:"pool,omitempty"`
	// Message says what happened in one sentence.
	Message string    `json:"message"`
	Time    time.Time `json:"time"`
	// UpdateID is the update it happened in, when there is one.
	UpdateID int64 `json:"update_id,omitempty"`
	// ErrorKind is where a failure came from (source, compute, timeout ...).
	ErrorKind string `json:"error_kind,omitempty"`
	// Table is the table of a freshness event.
	Table string `json:"table,omitempty"`
	// Details holds what is particular to the event, such as the bound
	// and the age of a freshness event.
	Details map[string]any `json:"details,omitempty"`
}

// Payload is the JSON body a target of the json format receives.
type Payload struct {
	Version int `json:"version"`
	// ID identifies the delivery; a retry of it sends the same ID, so a
	// receiver can drop a repeat.
	Delivery string `json:"id"`
	// Service is the name of the service (stream.yaml's name).
	Service string `json:"service"`
	Notice
}

// Target is a webhook.
type Target struct {
	Name string
	URL  string
	// Secret, when set, signs each request (X-Stream-Signature).
	Secret string
	// Format is FormatJSON (the default) or FormatSlack.
	Format string
	// Timeout bounds one attempt. 0 is DefaultTimeout.
	Timeout time.Duration
	// Retries is how many times a failed delivery is tried again. A
	// negative value is DefaultRetries.
	Retries int
	// Backoff is the delay before the first retry; it doubles after each.
	// 0 is DefaultBackoff.
	Backoff time.Duration
}

// Rule sends the notices of some events to some targets.
type Rule struct {
	// Events are the events the rule matches (Events).
	Events []string
	// Pipelines limits the rule to these pipelines; empty matches every
	// pipeline, and the notices of a pool.
	Pipelines []string
	// Targets are the names of the targets that get the notices.
	Targets []string
}

// Result is the outcome of one notice at one target.
type Result struct {
	Target   string
	Notice   Notice
	Outcome  string // Delivered, Failed or Dropped
	Attempts int
	Err      error
}

// Option configures a Notifier.
type Option func(*options)

type options struct {
	onResult func(Result)
	queue    int
	client   *http.Client
	now      func() time.Time
}

// OnResult sets a function that gets the outcome of every delivery. It is
// called from the target's worker, or from Send for a dropped notice, and
// must not block.
func OnResult(report func(Result)) Option {
	return func(settings *options) { settings.onResult = report }
}

// QueueSize sets how many notices may wait per target. A notice that
// finds the queue full is dropped. The default is DefaultQueue.
func QueueSize(size int) Option {
	return func(settings *options) { settings.queue = max(size, 1) }
}

// Client sets the HTTP client. Each attempt is bounded by the target's
// Timeout whatever the client's own timeout.
func Client(client *http.Client) Option {
	return func(settings *options) { settings.client = client }
}

// Notifier delivers notices to targets by rules. Make it with New, call
// Send as things happen, and Close when the service stops.
type Notifier struct {
	service string
	rules   []Rule
	options options
	workers map[string]*worker
	order   []string // target names in the order given

	guard  sync.Mutex
	closed bool
	group  sync.WaitGroup
}

type worker struct {
	target Target
	queue  chan delivery
	stop   chan struct{} // closed when Close gives up waiting
}

type delivery struct {
	identity string
	notice   Notice
}

// New checks the targets and rules and starts one worker per target. A
// Notifier with no targets is valid and sends nothing.
func New(service string, targets []Target, rules []Rule, opts ...Option) (*Notifier, error) {
	settings := options{queue: DefaultQueue, client: &http.Client{}, now: time.Now}
	for _, option := range opts {
		option(&settings)
	}
	notifier := &Notifier{service: service, options: settings, workers: map[string]*worker{}}
	var errs []error
	for _, target := range targets {
		if err := target.check(); err != nil {
			errs = append(errs, err)
			continue
		}
		if _, twice := notifier.workers[target.Name]; twice {
			errs = append(errs, fmt.Errorf("notifications: target %s is defined twice", target.Name))
			continue
		}
		if target.Format == "" {
			target.Format = FormatJSON
		}
		if target.Timeout <= 0 {
			target.Timeout = DefaultTimeout
		}
		if target.Retries < 0 {
			target.Retries = DefaultRetries
		}
		if target.Backoff <= 0 {
			target.Backoff = DefaultBackoff
		}
		notifier.workers[target.Name] = &worker{target: target, queue: make(chan delivery, settings.queue), stop: make(chan struct{})}
		notifier.order = append(notifier.order, target.Name)
	}
	for i, rule := range rules {
		if err := notifier.checkRule(rule); err != nil {
			errs = append(errs, fmt.Errorf("notifications: rule %d: %w", i+1, err))
			continue
		}
		notifier.rules = append(notifier.rules, Rule{Events: slices.Clone(rule.Events),
			Pipelines: slices.Clone(rule.Pipelines), Targets: slices.Clone(rule.Targets)})
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	for _, name := range notifier.order {
		one := notifier.workers[name]
		notifier.group.Go(func() { notifier.run(one) })
	}
	return notifier, nil
}

// check checks a target before it is used.
func (target Target) check() error {
	if target.Name == "" {
		return errors.New("notifications: a target needs a name")
	}
	if !strings.HasPrefix(target.URL, "http://") && !strings.HasPrefix(target.URL, "https://") {
		return fmt.Errorf("notifications: target %s: the url must be an http:// or https:// URL", target.Name)
	}
	if target.Format != "" && !slices.Contains(Formats, target.Format) {
		return fmt.Errorf("notifications: target %s: format %q is not one of %s", target.Name, target.Format, strings.Join(Formats, ", "))
	}
	return nil
}

// checkRule checks that a rule names known events and targets.
func (notifier *Notifier) checkRule(rule Rule) error {
	if len(rule.Events) == 0 {
		return errors.New("it names no event")
	}
	if len(rule.Targets) == 0 {
		return errors.New("it names no target")
	}
	for _, event := range rule.Events {
		if !slices.Contains(Events, event) {
			return fmt.Errorf("unknown event %q (events: %s)", event, strings.Join(Events, ", "))
		}
	}
	for _, name := range rule.Targets {
		if _, known := notifier.workers[name]; !known {
			return fmt.Errorf("unknown target %q", name)
		}
	}
	return nil
}

// Targets returns the names of the targets, in the order given.
func (notifier *Notifier) Targets() []string {
	if notifier == nil {
		return nil
	}
	return slices.Clone(notifier.order)
}

// Send queues the notice for every target whose rules match it, and
// returns at once. A nil Notifier sends nothing.
func (notifier *Notifier) Send(notice Notice) {
	if notifier == nil {
		return
	}
	if notice.Time.IsZero() {
		notice.Time = notifier.options.now()
	}
	notice.Time = notice.Time.UTC()
	var targets []string
	for _, rule := range notifier.rules {
		if !slices.Contains(rule.Events, notice.Event) {
			continue
		}
		if len(rule.Pipelines) > 0 && !slices.Contains(rule.Pipelines, notice.Pipeline) {
			continue
		}
		for _, name := range rule.Targets {
			if !slices.Contains(targets, name) {
				targets = append(targets, name)
			}
		}
	}
	if len(targets) == 0 {
		return
	}
	notifier.guard.Lock()
	defer notifier.guard.Unlock()
	if notifier.closed {
		return
	}
	for _, name := range targets {
		one := notifier.workers[name]
		select {
		case one.queue <- delivery{identity: newIdentity(), notice: notice}:
		default:
			notifier.report(Result{Target: name, Notice: notice, Outcome: Dropped,
				Err: fmt.Errorf("the queue of target %s is full (%d notices)", name, cap(one.queue))})
		}
	}
}

// Close stops taking notices and waits until the queued ones are
// delivered or ctx ends. What is still queued then is dropped.
func (notifier *Notifier) Close(ctx context.Context) error {
	if notifier == nil {
		return nil
	}
	notifier.guard.Lock()
	if !notifier.closed {
		notifier.closed = true
		for _, name := range notifier.order {
			close(notifier.workers[name].queue)
		}
	}
	notifier.guard.Unlock()
	done := make(chan struct{})
	go func() {
		notifier.group.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, name := range notifier.order {
			select {
			case <-notifier.workers[name].stop:
			default:
				close(notifier.workers[name].stop)
			}
		}
		<-done
		return context.Cause(ctx)
	}
}

// run delivers the notices of one target, one at a time.
func (notifier *Notifier) run(one *worker) {
	for item := range one.queue {
		select {
		case <-one.stop:
			notifier.report(Result{Target: one.target.Name, Notice: item.notice, Outcome: Dropped,
				Err: errors.New("the service stopped before the notice was delivered")})
			continue
		default:
		}
		attempts, err := notifier.deliver(one, item)
		outcome := Delivered
		if err != nil {
			outcome = Failed
		}
		notifier.report(Result{Target: one.target.Name, Notice: item.notice, Outcome: outcome, Attempts: attempts, Err: err})
	}
}

func (notifier *Notifier) report(result Result) {
	if notifier.options.onResult != nil {
		notifier.options.onResult(result)
	}
}

// deliver posts one notice, trying again on a network error or a 5xx or
// 429 answer. It returns how many attempts it made.
func (notifier *Notifier) deliver(one *worker, item delivery) (int, error) {
	body, err := notifier.body(one.target, item)
	if err != nil {
		return 0, err
	}
	delay := one.target.Backoff
	for attempt := 1; ; attempt++ {
		retry, err := notifier.post(one, item, body)
		if err == nil {
			return attempt, nil
		}
		if !retry || attempt > one.target.Retries {
			return attempt, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-one.stop:
			timer.Stop()
			return attempt, fmt.Errorf("%w; the service stopped before another attempt", err)
		case <-timer.C:
		}
		delay *= 2
	}
}

// post makes one attempt. retry says whether another may succeed.
func (notifier *Notifier) post(one *worker, item delivery, body []byte) (retry bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), one.target.Timeout)
	defer cancel()
	go func() {
		select {
		case <-one.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, one.target.URL, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "stream-notify/1")
	request.Header.Set("X-Stream-Event", item.notice.Event)
	request.Header.Set("X-Stream-Delivery", item.identity)
	if one.target.Secret != "" {
		stamp := strconv.FormatInt(notifier.options.now().Unix(), 10)
		request.Header.Set("X-Stream-Timestamp", stamp)
		request.Header.Set("X-Stream-Signature", Sign(one.target.Secret, stamp, body))
	}
	response, err := notifier.options.client.Do(request)
	if err != nil {
		// The URL may hold a token (a Slack webhook does): say which
		// target failed, not where it points.
		if urlErr, found := errors.AsType[*url.Error](err); found {
			err = urlErr.Err
		}
		return true, fmt.Errorf("target %s: %w", one.target.Name, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	response.Body.Close()
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return false, nil
	}
	retry = response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests
	return retry, fmt.Errorf("target %s answered %s", one.target.Name, response.Status)
}

// body builds the request body in the target's format.
func (notifier *Notifier) body(target Target, item delivery) ([]byte, error) {
	if target.Format == FormatSlack {
		return json.Marshal(map[string]string{"text": notifier.Text(item.notice)})
	}
	return json.Marshal(Payload{Version: PayloadVersion, Delivery: item.identity, Service: notifier.service, Notice: item.notice})
}

// Text is the one-line text of a notice, as the slack format sends it:
// "[shop] orders: update 12 failed (source): ...".
func (notifier *Notifier) Text(notice Notice) string {
	subject := notice.Pipeline
	if subject == "" && notice.Pool != "" {
		subject = "pool " + notice.Pool
	}
	prefix := "[" + notifier.service + "]"
	if subject != "" {
		prefix += " " + subject + ":"
	}
	return prefix + " " + notice.Message
}

// Sign returns the X-Stream-Signature of a body sent at stamp (the
// X-Stream-Timestamp header): "sha256=" and the hex HMAC-SHA256 of the
// stamp, a ".", and the body. A receiver computes the same and compares
// with hmac.Equal, and refuses a stamp too far from its own clock.
func Sign(secret, stamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(stamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// newIdentity returns a random delivery ID.
func newIdentity() string {
	var random [12]byte
	_, _ = rand.Read(random[:])
	return hex.EncodeToString(random[:])
}
