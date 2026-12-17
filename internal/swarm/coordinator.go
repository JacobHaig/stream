package swarm

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// recordFormat numbers the layout of a Record. Start refuses any other.
const recordFormat = 1

// Record is everything a new coordinator needs to carry on from an old one.
type Record struct {
	Format int `json:"format"`
	// Version counts the records of a swarm, from 1.
	Version uint64 `json:"version"`
	// Term is that of the coordinator that wrote the record.
	Term uint64 `json:"term"`
	// Grants is how many grants were ever made.
	Grants uint64      `json:"grants"`
	Slots  []Placement `json:"slots"`
}

// Placement is where a slot is.
type Placement struct {
	Slot Slot `json:"slot"`
	// Worker is the owner, or empty.
	Worker WorkerID `json:"worker,omitempty"`
	Token  Token    `json:"token"`
	// Stopping says that the owner has been asked to release the slot. That
	// is never taken back, because the owner may have done it already.
	Stopping bool `json:"stopping,omitempty"`
	// Next is the worker that gets the slot after that.
	Next WorkerID `json:"next,omitempty"`
}

// Journal keeps the records. Append must be durable when it returns, and
// must fail if a record with the same Version or a later one exists: that is
// what stops a coordinator that has been replaced. On a storage.Bucket it is
// a PutIfAbsent of a key made from the Version.
type Journal interface {
	Append(Record) error
}

// Config is what a coordinator needs to know.
type Config struct {
	// Pipelines holds the number of slots of each pipeline.
	Pipelines map[string]int
	// TTL is how long a worker holds its slots after a heartbeat.
	TTL time.Duration
	// Allowance is how much longer the coordinator waits before it gives a
	// silent worker's slots away. It must cover how far apart the clocks of
	// two machines can drift in one TTL.
	Allowance time.Duration
	Journal   Journal
}

type member struct {
	renewed time.Time
	leaving bool
}

// round is the open epoch of a pipeline.
type round struct {
	epoch   uint64
	attempt Version
	results map[int][]byte // of this attempt, by slot number
}

// Coordinator assigns the slots and collects the results of each epoch. It
// is not safe for concurrent use. Times passed to it must come from one
// clock and never go back.
type Coordinator struct {
	config  Config
	term    uint64
	until   time.Time // leads until then
	version uint64
	grants  uint64
	slots   []Slot // sorted
	places  map[Slot]*Placement
	members map[WorkerID]*member
	rounds  map[string]*round
	// attempts counts the attempts of this term, over all pipelines.
	attempts uint64
	changed  bool  // since the last record
	failed   error // why it must not be used any more
}

// Start returns the coordinator of a term, which leads until the given time.
// last is the latest record of the journal, or the zero Record for a new
// swarm.
//
// The caller has won the term, and the coordinator before it must have
// stopped leading by its own clock. If Start fails because another record
// was appended in the meantime, read the latest one and try again.
func Start(config Config, last Record, term uint64, now, until time.Time) (*Coordinator, error) {
	if config.TTL <= 0 || config.Allowance <= 0 {
		return nil, errors.New("swarm: the TTL and the allowance must be more than zero")
	}
	if last.Version > 0 && last.Format != recordFormat {
		return nil, fmt.Errorf("swarm: the last record has format %d, this program reads format %d", last.Format, recordFormat)
	}
	if term <= last.Term {
		return nil, fmt.Errorf("%w: term %d is not after term %d of the last record", ErrDeposed, term, last.Term)
	}
	coordinator := &Coordinator{config: config, term: term, until: until, version: last.Version, grants: last.Grants,
		places: map[Slot]*Placement{}, members: map[WorkerID]*member{}, rounds: map[string]*round{}}
	for pipeline, count := range config.Pipelines {
		if count <= 0 {
			return nil, fmt.Errorf("swarm: pipeline %q has %d slots", pipeline, count)
		}
		for number := range count {
			slot := Slot{Pipeline: pipeline, Number: number}
			coordinator.slots = append(coordinator.slots, slot)
			coordinator.places[slot] = &Placement{Slot: slot}
		}
	}
	slices.SortFunc(coordinator.slots, compareSlots)
	if last.Version > 0 && len(last.Slots) != len(coordinator.slots) {
		return nil, fmt.Errorf("swarm: the last record has %d slots, the pipelines have %d", len(last.Slots), len(coordinator.slots))
	}
	for _, placement := range last.Slots {
		if coordinator.places[placement.Slot] == nil {
			return nil, fmt.Errorf("swarm: the last record has slot %d of pipeline %q, which the pipelines do not",
				placement.Slot.Number, placement.Slot.Pipeline)
		}
		coordinator.places[placement.Slot] = &placement
		if placement.Worker != "" {
			// When it was last heard is not known. It may have been just now.
			coordinator.members[placement.Worker] = &member{renewed: now}
		}
	}
	// The first record is written even if nothing moved. It is what makes
	// the next record of an earlier coordinator fail.
	coordinator.changed = true
	if err := coordinator.Tick(now); err != nil {
		return nil, err
	}
	return coordinator, nil
}

// Lead extends the time the coordinator leads.
func (coordinator *Coordinator) Lead(until time.Time) { coordinator.until = until }

// Tick takes the slots of silent workers away and moves slots that should
// move. Call it a few times in every TTL.
func (coordinator *Coordinator) Tick(now time.Time) error {
	if err := coordinator.leads(now); err != nil {
		return err
	}
	for _, worker := range slices.Sorted(maps.Keys(coordinator.members)) {
		// By the monotonic clock alone: a wall clock that is set forward
		// must not cut a lease short.
		if now.Sub(coordinator.members[worker].renewed) >= coordinator.config.TTL+coordinator.config.Allowance {
			delete(coordinator.members, worker)
			for _, slot := range coordinator.slots {
				if place := coordinator.places[slot]; place.Worker == worker {
					coordinator.free(place)
				}
			}
		}
	}
	coordinator.place()
	return coordinator.save()
}

// Heartbeat renews a worker's lease, or lets it join, and returns what the
// worker may hold.
func (coordinator *Coordinator) Heartbeat(now time.Time, beat Heartbeat) (Reply, error) {
	if err := coordinator.leads(now); err != nil {
		return Reply{}, err
	}
	if beat.Worker == "" {
		return Reply{}, errors.New("swarm: a heartbeat without a worker ID")
	}
	sender := coordinator.members[beat.Worker]
	if sender == nil {
		sender = &member{}
		coordinator.members[beat.Worker] = sender
	}
	sender.renewed = now
	sender.leaving = sender.leaving || beat.Leaving
	for _, slot := range coordinator.slots {
		if place := coordinator.places[slot]; place.Worker == beat.Worker && slices.Contains(beat.Released, place.Token) {
			coordinator.free(place)
		}
	}
	if err := coordinator.Tick(now); err != nil {
		return Reply{}, err
	}
	reply := Reply{Beat: beat.Number, Version: Version{Term: coordinator.term, Number: coordinator.version}, TTL: coordinator.config.TTL}
	for _, slot := range coordinator.slots {
		if place := coordinator.places[slot]; place.Worker == beat.Worker {
			reply.Grants = append(reply.Grants, Grant{Slot: slot, Token: place.Token, Stop: place.Stopping})
		}
	}
	return reply, nil
}

// Begin opens an epoch of a pipeline. It fails with ErrUnsettled while a
// slot has no owner or is moving; try again later. Until Close, slots of the
// pipeline move only if their worker is lost, and each loss starts a new
// attempt at the epoch.
func (coordinator *Coordinator) Begin(now time.Time, pipeline string, epoch uint64) error {
	if err := coordinator.Tick(now); err != nil {
		return err
	}
	if coordinator.config.Pipelines[pipeline] == 0 {
		return fmt.Errorf("swarm: no pipeline %q", pipeline)
	}
	if open := coordinator.rounds[pipeline]; open != nil {
		return fmt.Errorf("swarm: epoch %d of pipeline %q is still open", open.epoch, pipeline)
	}
	for number := range coordinator.config.Pipelines[pipeline] {
		if place := coordinator.places[Slot{Pipeline: pipeline, Number: number}]; place.Worker == "" || place.Stopping {
			return fmt.Errorf("%w: slot %d of pipeline %q", ErrUnsettled, number, pipeline)
		}
	}
	open := &round{epoch: epoch}
	coordinator.rounds[pipeline] = open
	coordinator.restart(open)
	return nil
}

// Pending returns the work of a pipeline's open epoch that has no result yet.
// It is empty while a slot has no owner, because every slot needs rows from
// all the others. The work changes when a worker is lost, so send it again
// from time to time. A worker that already has the work can ignore it.
func (coordinator *Coordinator) Pending(pipeline string) []Work {
	open := coordinator.rounds[pipeline]
	if open == nil {
		return nil
	}
	owners := make([]WorkerID, coordinator.config.Pipelines[pipeline])
	for number := range owners {
		owners[number] = coordinator.places[Slot{Pipeline: pipeline, Number: number}].Worker
		if owners[number] == "" {
			return nil
		}
	}
	var pending []Work
	for number := range owners {
		if _, reported := open.results[number]; !reported {
			place := coordinator.places[Slot{Pipeline: pipeline, Number: number}]
			pending = append(pending, Work{Slot: place.Slot, Epoch: open.epoch, Attempt: open.attempt, Token: place.Token, Owners: owners})
		}
	}
	return pending
}

// Report takes a result, or refuses it with ErrStale. A result that is sent
// twice is taken once, and the second time is not an error.
func (coordinator *Coordinator) Report(now time.Time, report Report) error {
	if err := coordinator.leads(now); err != nil {
		return err
	}
	open, place := coordinator.rounds[report.Slot.Pipeline], coordinator.places[report.Slot]
	if open == nil || open.epoch != report.Epoch {
		return fmt.Errorf("%w: epoch %d of pipeline %q is not open", ErrStale, report.Epoch, report.Slot.Pipeline)
	}
	if open.attempt != report.Attempt {
		return fmt.Errorf("%w: epoch %d of pipeline %q has been started again", ErrStale, report.Epoch, report.Slot.Pipeline)
	}
	if place == nil || place.Worker == "" || place.Token != report.Token {
		return fmt.Errorf("%w: slot %d of pipeline %q has been granted again", ErrStale, report.Slot.Number, report.Slot.Pipeline)
	}
	if _, reported := open.results[report.Slot.Number]; !reported {
		open.results[report.Slot.Number] = report.Result
	}
	return nil
}

// Results returns the results of a pipeline's open epoch by slot number, and
// whether all of them are in. The caller then commits the epoch and calls
// Close.
func (coordinator *Coordinator) Results(pipeline string) ([][]byte, bool) {
	open, count := coordinator.rounds[pipeline], coordinator.config.Pipelines[pipeline]
	if open == nil || len(open.results) < count {
		return nil, false
	}
	results := make([][]byte, count)
	for number := range results {
		results[number] = open.results[number]
	}
	return results, true
}

// Close ends the open epoch of a pipeline, committed or given up, and starts
// the moves that were waiting for that.
//
// Look for the epoch's commit record while the epoch is open, and close it
// if there is one. A coordinator that was replaced can have decided to commit
// the epoch, and its record can land after this one opened the same epoch.
func (coordinator *Coordinator) Close(now time.Time, pipeline string) error {
	delete(coordinator.rounds, pipeline)
	return coordinator.Tick(now)
}

func (coordinator *Coordinator) leads(now time.Time) error {
	if coordinator.failed != nil {
		return coordinator.failed
	}
	if elapsed(coordinator.until, now) >= 0 {
		coordinator.failed = fmt.Errorf("%w: term %d ran out", ErrDeposed, coordinator.term)
	}
	return coordinator.failed
}

// free takes a slot from its owner. If an epoch is open it starts again: the
// slot's next owner needs the rows of every other slot, and the owners of
// those have to send them once more.
func (coordinator *Coordinator) free(place *Placement) {
	place.Worker, place.Token, place.Stopping = "", Token{}, false
	if open := coordinator.rounds[place.Slot.Pipeline]; open != nil {
		coordinator.restart(open)
	}
	coordinator.changed = true
}

// restart begins an attempt at an epoch, with no results.
func (coordinator *Coordinator) restart(open *round) {
	coordinator.attempts++
	open.attempt = Version{Term: coordinator.term, Number: coordinator.attempts}
	open.results = map[int][]byte{}
}

// place grants the free slots and starts the moves that balance asks for.
func (coordinator *Coordinator) place() {
	var workers []WorkerID
	for worker, candidate := range coordinator.members {
		if !candidate.leaving {
			workers = append(workers, worker)
		}
	}
	slices.Sort(workers)
	current := make(map[Slot]WorkerID, len(coordinator.slots))
	for slot, place := range coordinator.places {
		current[slot] = place.Worker
		if place.Next != "" {
			current[slot] = place.Next // it counts as there already
		}
	}
	wanted := balance(coordinator.slots, current, workers)
	for _, slot := range coordinator.slots {
		place, want := coordinator.places[slot], wanted[slot]
		switch {
		case place.Worker == "" && want != "":
			coordinator.grants++
			place.Worker, place.Next = want, ""
			place.Token = Token{Term: coordinator.term, Grant: coordinator.grants}
		case place.Worker == "" || place.Stopping:
			if place.Next == want {
				continue
			}
			place.Next = want
		case want != "" && want != place.Worker && coordinator.rounds[slot.Pipeline] == nil:
			place.Stopping, place.Next = true, want
		default:
			continue
		}
		coordinator.changed = true
	}
}

// save appends a record if anything changed. Nobody has been told of the
// change yet. If it cannot be saved nobody may be, so the coordinator is
// finished.
func (coordinator *Coordinator) save() error {
	if !coordinator.changed {
		return nil
	}
	record := Record{Format: recordFormat, Version: coordinator.version + 1, Term: coordinator.term, Grants: coordinator.grants}
	for _, slot := range coordinator.slots {
		record.Slots = append(record.Slots, *coordinator.places[slot])
	}
	if err := coordinator.config.Journal.Append(record); err != nil {
		coordinator.failed = fmt.Errorf("%w: save record %d: %w", ErrDeposed, record.Version, err)
		return coordinator.failed
	}
	coordinator.version, coordinator.changed = record.Version, false
	return nil
}
