package swarm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

const (
	testTTL       = 300 * time.Millisecond
	testAllowance = 50 * time.Millisecond
)

// bucketJournal keeps the records in a bucket, as a real one would.
type bucketJournal struct {
	bucket storage.Bucket
	last   Record
}

func newBucketJournal() *bucketJournal { return &bucketJournal{bucket: storage.NewMem()} }

func (journal *bucketJournal) Append(record Record) error {
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("control/assignments/%020d.json", record.Version)
	if err := journal.bucket.PutIfAbsent(context.Background(), key, bytes.NewReader(encoded)); err != nil {
		return err
	}
	journal.last = Record{}
	return json.Unmarshal(encoded, &journal.last)
}

// rig is a coordinator and some workers that talk without delay.
type rig struct {
	test        *testing.T
	now         time.Time
	journal     *bucketJournal
	config      Config
	coordinator *Coordinator
}

func newRig(t *testing.T, pipelines map[string]int) *rig {
	t.Helper()
	journal := newBucketJournal()
	setup := &rig{test: t, now: time.Unix(1_000_000, 0), journal: journal,
		config: Config{Pipelines: pipelines, TTL: testTTL, Allowance: testAllowance, Journal: journal}}
	setup.start(1)
	return setup
}

func (setup *rig) start(term uint64) {
	setup.test.Helper()
	coordinator, err := Start(setup.config, setup.journal.last, term, setup.now, setup.now.Add(time.Hour))
	if err != nil {
		setup.test.Fatal(err)
	}
	setup.coordinator = coordinator
}

func (setup *rig) beat(workers ...*Worker) {
	setup.test.Helper()
	for _, worker := range workers {
		reply, err := setup.coordinator.Heartbeat(setup.now, worker.Heartbeat(setup.now))
		if err != nil {
			setup.test.Fatal(err)
		}
		if !worker.Receive(setup.now, reply) {
			setup.test.Fatalf("%s ignored a fresh reply", worker.name)
		}
	}
}

func (setup *rig) must(err error) {
	setup.test.Helper()
	if err != nil {
		setup.test.Fatal(err)
	}
}

func (setup *rig) wants(err, want error) {
	setup.test.Helper()
	if !errors.Is(err, want) {
		setup.test.Fatalf("got error %v, want %v", err, want)
	}
}

func reportOf(work Work) Report {
	return Report{Slot: work.Slot, Epoch: work.Epoch, Attempt: work.Attempt, Token: work.Token, Result: []byte("rows")}
}

// The distributed plan's check 2.5: a worker that stalls for longer than its
// lease and then reports is refused.
func TestStalledWorkerReportsLate(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 2})
	stalled, healthy := NewWorker("stalled"), NewWorker("healthy")
	setup.beat(stalled, healthy)
	setup.must(setup.coordinator.Close(setup.now, "orders")) // moves one slot over
	for _, grant := range stalled.Grants(setup.now) {
		if grant.Stop {
			t.Fatal("the first reply already asks to stop")
		}
	}
	setup.beat(stalled)
	for _, grant := range stalled.Grants(setup.now) {
		if grant.Stop {
			stalled.Release(grant.Slot)
		}
	}
	setup.beat(stalled, healthy)
	if len(stalled.Grants(setup.now)) != 1 || len(healthy.Grants(setup.now)) != 1 {
		t.Fatalf("stalled has %v, healthy has %v", stalled.Grants(setup.now), healthy.Grants(setup.now))
	}

	setup.must(setup.coordinator.Begin(setup.now, "orders", 7))
	first := setup.coordinator.Pending("orders")
	if len(first) != 2 {
		t.Fatalf("got %d pieces of work, want 2", len(first))
	}
	mine := first[stalled.Grants(setup.now)[0].Slot.Number]
	other := first[healthy.Grants(setup.now)[0].Slot.Number]
	setup.must(setup.coordinator.Report(setup.now, reportOf(other)))

	// stalled says nothing for longer than its lease.
	for range 8 {
		setup.now = setup.now.Add(testTTL / 6)
		setup.beat(healthy)
	}
	if _, holds := stalled.Holds(setup.now, mine.Slot); holds {
		t.Error("the stalled worker still believes in its lease")
	}
	if got := len(healthy.Grants(setup.now)); got != 2 {
		t.Fatalf("the healthy worker has %d slots, want both", got)
	}
	setup.wants(setup.coordinator.Report(setup.now, reportOf(mine)), ErrStale)
	// The healthy worker's own result is of the attempt that was given up.
	setup.wants(setup.coordinator.Report(setup.now, reportOf(other)), ErrStale)
	if _, complete := setup.coordinator.Results("orders"); complete {
		t.Fatal("the epoch is complete without a result")
	}

	second := setup.coordinator.Pending("orders")
	if len(second) != 2 {
		t.Fatalf("the new attempt has %d pieces of work, want both slots", len(second))
	}
	for _, work := range second {
		if !first[0].Attempt.before(work.Attempt) {
			t.Errorf("attempt %v does not come after %v", work.Attempt, first[0].Attempt)
		}
		// Right attempt, but the token of an earlier grant.
		forged := reportOf(work)
		forged.Token = Token{Term: 1, Grant: 99}
		setup.wants(setup.coordinator.Report(setup.now, forged), ErrStale)
		setup.must(setup.coordinator.Report(setup.now, reportOf(work)))
		setup.must(setup.coordinator.Report(setup.now, reportOf(work))) // sent twice
	}
	if results, complete := setup.coordinator.Results("orders"); !complete || len(results) != 2 {
		t.Fatalf("got %d results, complete %v", len(results), complete)
	}
	setup.must(setup.coordinator.Close(setup.now, "orders"))
	setup.wants(setup.coordinator.Report(setup.now, reportOf(second[0])), ErrStale)
}

func TestPlannedMoveWaitsForTheEpochAndTheRelease(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 2})
	first, second := NewWorker("first"), NewWorker("second")
	setup.beat(first)
	setup.must(setup.coordinator.Begin(setup.now, "orders", 1))
	setup.beat(second, first)
	for _, grant := range first.Grants(setup.now) {
		if grant.Stop {
			t.Fatal("a slot was asked for while its epoch was open")
		}
	}
	for _, work := range setup.coordinator.Pending("orders") {
		setup.must(setup.coordinator.Report(setup.now, reportOf(work)))
	}
	setup.must(setup.coordinator.Close(setup.now, "orders"))
	setup.wants(setup.coordinator.Begin(setup.now, "orders", 2), ErrUnsettled)

	setup.beat(first, second)
	if got := len(second.Grants(setup.now)); got != 0 {
		t.Fatalf("second has %d slots before first released one", got)
	}
	for _, grant := range first.Grants(setup.now) {
		if grant.Stop {
			first.Release(grant.Slot)
			if _, holds := first.Holds(setup.now, grant.Slot); holds {
				t.Error("first still holds what it released")
			}
		}
	}
	setup.beat(first, second)
	if got := len(second.Grants(setup.now)); got != 1 {
		t.Fatalf("second has %d slots, want 1", got)
	}
	setup.must(setup.coordinator.Begin(setup.now, "orders", 2))
}

// A reply that was sent before the coordinator heard of a release must not
// hand the slot back.
func TestReleaseIsFinal(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 1})
	worker := NewWorker("only")
	setup.beat(worker)
	slot := worker.Grants(setup.now)[0].Slot
	late, err := setup.coordinator.Heartbeat(setup.now, worker.Heartbeat(setup.now))
	setup.must(err)
	worker.Release(slot)
	if !worker.Receive(setup.now, late) {
		t.Fatal("the reply was ignored")
	}
	if _, holds := worker.Holds(setup.now, slot); holds {
		t.Fatal("a released slot came back with its old token")
	}
	setup.beat(worker) // the release arrives; the slot is granted afresh
	if _, holds := worker.Holds(setup.now, slot); !holds {
		t.Fatal("the new grant was not taken")
	}
}

func TestLeavingWorkerIsEmptied(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 4})
	leaving, staying := NewWorker("leaving"), NewWorker("staying")
	setup.beat(leaving)
	leaving.Leave()
	setup.beat(leaving)
	if got := len(leaving.Grants(setup.now)); got != 4 {
		t.Fatalf("with nobody to take over, leaving has %d slots, want 4", got)
	}
	setup.beat(staying, leaving)
	for _, grant := range leaving.Grants(setup.now) {
		if !grant.Stop {
			t.Errorf("leaving was not asked for %v", grant.Slot)
		}
		leaving.Release(grant.Slot)
	}
	setup.beat(leaving, staying)
	if left, taken := len(leaving.Grants(setup.now)), len(staying.Grants(setup.now)); left != 0 || taken != 4 {
		t.Fatalf("leaving has %d slots and staying has %d, want 0 and 4", left, taken)
	}
}

func TestNewCoordinatorKeepsOwners(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 2})
	heard, silent := NewWorker("heard"), NewWorker("silent")
	setup.beat(heard, silent)
	setup.beat(heard)
	heard.Release(heard.Grants(setup.now)[0].Slot)
	setup.beat(heard, silent)
	before := heard.Grants(setup.now)
	old := setup.coordinator

	setup.now = setup.now.Add(testTTL - 1)
	setup.start(2)
	setup.beat(heard)
	if after := heard.Grants(setup.now); len(after) != 1 || after[0] != before[0] {
		t.Fatalf("heard had %v and now has %v", before, after)
	}
	// silent may have been heard by the old coordinator a moment ago, so it
	// keeps its slot for a full lease from now.
	setup.now = setup.now.Add(testTTL)
	setup.beat(heard)
	if got := len(heard.Grants(setup.now)); got != 1 {
		t.Fatalf("silent lost its slot too early: heard has %d", got)
	}
	setup.now = setup.now.Add(testAllowance)
	setup.beat(heard)
	if got := len(heard.Grants(setup.now)); got != 2 {
		t.Fatalf("heard has %d slots, want both", got)
	}

	// The old coordinator believes it leads. It cannot save a decision, and
	// does not answer again.
	_, err := old.Heartbeat(setup.now, NewWorker("late").Heartbeat(setup.now))
	setup.wants(err, ErrDeposed)
	setup.wants(err, storage.ErrExists)
	setup.wants(old.Begin(setup.now, "orders", 1), ErrDeposed)
}

// The coordinator counts from when it hears a heartbeat, so a worker that
// counted from a reply that took long would hold on for too long.
func TestLeaseCountsFromTheHeartbeat(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 1})
	worker := NewWorker("only")
	reply, err := setup.coordinator.Heartbeat(setup.now, worker.Heartbeat(setup.now))
	setup.must(err)
	slot := reply.Grants[0].Slot
	setup.now = setup.now.Add(testTTL - 1)
	if !worker.Receive(setup.now, reply) {
		t.Fatal("a reply within the lease was ignored")
	}
	if _, holds := worker.Holds(setup.now, slot); !holds {
		t.Fatal("the worker does not hold what it was granted")
	}
	setup.now = setup.now.Add(1)
	if _, holds := worker.Holds(setup.now, slot); holds {
		t.Fatal("the lease outlives the heartbeat by more than a TTL")
	}
	late, err := setup.coordinator.Heartbeat(setup.now, worker.Heartbeat(setup.now))
	setup.must(err)
	setup.now = setup.now.Add(testTTL)
	if worker.Receive(setup.now, late) {
		t.Fatal("a reply that came after its lease was taken")
	}
}

func TestWorkerIgnoresAReplacedCoordinator(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 1})
	worker := NewWorker("only")
	setup.beat(worker)
	older, err := setup.coordinator.Heartbeat(setup.now, worker.Heartbeat(setup.now))
	setup.must(err)
	setup.start(2)
	beat := worker.Heartbeat(setup.now)
	newer, err := setup.coordinator.Heartbeat(setup.now, beat)
	setup.must(err)
	if !worker.Receive(setup.now, newer) {
		t.Fatal("the new coordinator was ignored")
	}
	older.Beat = worker.Heartbeat(setup.now).Number // even for a fresh heartbeat
	if worker.Receive(setup.now, older) {
		t.Fatal("a reply of term 1 was taken after one of term 2")
	}
}

func TestLeadRunsOut(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 1})
	setup.coordinator.Lead(setup.now.Add(time.Second))
	setup.now = setup.now.Add(time.Second)
	setup.wants(setup.coordinator.Tick(setup.now), ErrDeposed)
	setup.coordinator.Lead(setup.now.Add(time.Hour)) // too late
	setup.wants(setup.coordinator.Tick(setup.now), ErrDeposed)
}

func TestStartRefuses(t *testing.T) {
	setup := newRig(t, map[string]int{"orders": 2})
	start := func(change func(*Config, *Record), term uint64) error {
		config, last := setup.config, setup.journal.last
		change(&config, &last)
		_, err := Start(config, last, term, setup.now, setup.now.Add(time.Hour))
		return err
	}
	setup.wants(start(func(*Config, *Record) {}, 1), ErrDeposed)
	for name, change := range map[string]func(*Config, *Record){
		"another number of slots": func(config *Config, _ *Record) { config.Pipelines = map[string]int{"orders": 3} },
		"another pipeline":        func(config *Config, _ *Record) { config.Pipelines = map[string]int{"sales": 2} },
		"no slots":                func(config *Config, _ *Record) { config.Pipelines = map[string]int{"orders": 0} },
		"another format":          func(_ *Config, last *Record) { last.Format = 2 },
		"no allowance":            func(config *Config, _ *Record) { config.Allowance = 0 },
	} {
		if err := start(change, 2); err == nil || errors.Is(err, ErrDeposed) {
			t.Errorf("%s: got error %v", name, err)
		}
	}
}
