package swarm

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// The simulation runs a whole swarm in one goroutine, on a clock of its own
// and from one seed: workers, coordinators that replace each other, and a
// network that loses, repeats, delays and reorders every message. Nothing in
// it waits or opens a connection.
//
// A pipeline's slots exchange rows in every epoch, as the slots of a real
// shuffle do: the state of a slot after an epoch depends on the state of all
// slots before it. So an epoch that is lost, run twice, run from the wrong
// state or fed with rows of the wrong epoch changes every later result, and
// the committed results are compared with a run that has no swarm at all.

const (
	simTick      = 10 * time.Millisecond
	simBeatEvery = 80 * time.Millisecond
	simSendEvery = 60 * time.Millisecond
	// Shorter than a worker's lease, so that a new coordinator starts while
	// workers still hold what the last one gave them.
	simLead       = 160 * time.Millisecond
	simFaultTime  = 15 * time.Second
	simHealTime   = 8 * time.Second
	simMaxWorkers = 7
	// simDrift is how much faster or slower than real time a clock may run.
	// The allowance covers 7.6%.
	simDrift = 0.05
)

// simPipelines mixes a pipeline in several slots with whole pipelines.
func simPipelines() map[string]int {
	return map[string]int{"orders": 5, "clicks": 3, "daily": 1, "hourly": 1}
}

// simClock is a machine's clock: it starts anywhere and drifts.
type simClock struct {
	offset time.Duration
	rate   float64
}

func (clock simClock) at(real time.Duration) time.Time {
	return time.Unix(1_700_000_000, 0).Add(clock.offset + time.Duration(float64(real)*clock.rate))
}

// rowsFor are the rows a slot sends to another one in an epoch: a function
// of the sender's committed state and nothing else.
func rowsFor(state, epoch uint64, consumer int) uint64 {
	return mix(state, epoch, uint64(consumer))
}

// nextState is the state of a slot after an epoch, from its state before and
// the rows every slot sent it.
func nextState(state, epoch uint64, received []uint64) uint64 {
	return mix(append([]uint64{state, epoch}, received...)...)
}

func mix(values ...uint64) uint64 {
	digest := fnv.New64a()
	for _, value := range values {
		digest.Write(binary.LittleEndian.AppendUint64(nil, value))
	}
	return digest.Sum64()
}

// reference returns a pipeline's states after some epochs, worked out in a
// plain loop.
func reference(slots int, epochs uint64) []uint64 {
	states := make([]uint64, slots)
	for epoch := uint64(1); epoch <= epochs; epoch++ {
		after := make([]uint64, slots)
		for consumer := range after {
			received := make([]uint64, slots)
			for producer := range received {
				received[producer] = rowsFor(states[producer], epoch, consumer)
			}
			after[consumer] = nextState(states[consumer], epoch, received)
		}
		states = after
	}
	return states
}

// simRows is one message of the exchange between workers.
type simRows struct {
	slot     Slot // the consumer
	producer int
	attempt  Version
	rows     uint64
}

// simJob is a slot's part of one attempt at an epoch, on a worker.
type simJob struct {
	work     Work
	before   uint64
	received map[int]uint64
	readyAt  time.Duration // when the computing is over
	done     bool
	after    uint64
}

type simWorker struct {
	node        *Worker
	clock       simClock
	pausedUntil time.Duration
	cutUntil    time.Duration // no message gets through until then
	nextBeat    time.Duration
	nextSend    time.Duration
	jobs        map[Slot]*simJob
}

type simCoordinator struct {
	core        *Coordinator
	term        uint64
	clock       simClock
	pausedUntil time.Duration
	nextSend    time.Duration
	// writing holds the epochs whose commit has been decided on and not yet
	// written. A pause can fall in between.
	writing map[string]simCommit
}

type simCommit struct {
	epoch  uint64
	states []uint64
}

// simMessage is something on its way.
type simMessage struct {
	due     time.Duration
	order   uint64
	deliver func()
}

type simStats struct {
	moves, failovers, staleReports, stalledReports, deposed, repeatedCommits, lateCommits, restarts, commits int
}

func (stats *simStats) add(other simStats) {
	stats.moves += other.moves
	stats.failovers += other.failovers
	stats.staleReports += other.staleReports
	stats.stalledReports += other.stalledReports
	stats.deposed += other.deposed
	stats.repeatedCommits += other.repeatedCommits
	stats.lateCommits += other.lateCommits
	stats.restarts += other.restarts
	stats.commits += other.commits
}

type simulation struct {
	random    *rand.Rand
	real      time.Duration
	faults    bool
	pipelines map[string]int
	names     []string

	workers      map[WorkerID]*simWorker
	started      int
	coordinators []*simCoordinator
	leadUntil    time.Duration // of the latest term
	journal      *bucketJournal

	messages []simMessage
	sent     uint64
	commits  storage.Bucket
	last     map[string]simCommit
	trace    uint64
	stats    simStats
}

func newSimulation(seed uint64) *simulation {
	sim := &simulation{random: rand.New(rand.NewPCG(seed, 7)), faults: true, pipelines: simPipelines(),
		workers: map[WorkerID]*simWorker{}, journal: newBucketJournal(), commits: storage.NewMem(), last: map[string]simCommit{}}
	sim.names = slices.Sorted(maps.Keys(sim.pipelines))
	for _, pipeline := range sim.names {
		sim.last[pipeline] = simCommit{states: make([]uint64, sim.pipelines[pipeline])}
	}
	for range 3 {
		sim.addWorker()
	}
	return sim
}

func (sim *simulation) chance(probability float64) bool { return sim.random.Float64() < probability }

func (sim *simulation) upTo(limit time.Duration) time.Duration {
	return time.Duration(sim.random.Int64N(int64(limit)))
}

func (sim *simulation) newClock() simClock {
	return simClock{offset: sim.upTo(time.Hour), rate: 1 - simDrift + 2*simDrift*sim.random.Float64()}
}

func (sim *simulation) addWorker() {
	sim.started++
	name := WorkerID(fmt.Sprintf("worker-%03d", sim.started))
	sim.workers[name] = &simWorker{node: NewWorker(name), clock: sim.newClock(), jobs: map[Slot]*simJob{}}
}

// send puts a message on the network.
func (sim *simulation) send(deliver func()) {
	copies := 1
	if sim.faults {
		if sim.chance(0.1) {
			return
		}
		if sim.chance(0.1) {
			copies = 2
		}
	}
	for range copies {
		delay := sim.upTo(20 * time.Millisecond)
		if sim.faults && sim.chance(0.05) {
			delay = sim.upTo(time.Second)
		}
		sim.sent++
		sim.messages = append(sim.messages, simMessage{due: sim.real + delay, order: sim.sent, deliver: deliver})
	}
}

func (sim *simulation) reachable(name WorkerID) *simWorker {
	worker := sim.workers[name]
	if worker == nil || sim.real < worker.cutUntil {
		return nil
	}
	return worker
}

// run goes on for some time and fails on the first broken promise.
func (sim *simulation) run(duration time.Duration) error {
	for end := sim.real + duration; sim.real < end; {
		sim.real += simTick
		if sim.faults {
			sim.breakSomething()
		}
		sim.elect()
		for _, coordinator := range slices.Clone(sim.coordinators) {
			if sim.real >= coordinator.pausedUntil {
				if err := sim.coordinate(coordinator); err != nil {
					return err
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(sim.workers)) {
			if worker := sim.workers[name]; sim.real >= worker.pausedUntil {
				sim.work(name, worker)
			}
		}
		if err := sim.deliver(); err != nil {
			return err
		}
		if err := sim.check(); err != nil {
			return err
		}
	}
	return nil
}

func (sim *simulation) deliver() error {
	var arrived []simMessage
	sim.messages = slices.DeleteFunc(sim.messages, func(message simMessage) bool {
		if message.due > sim.real {
			return false
		}
		arrived = append(arrived, message)
		return true
	})
	slices.SortFunc(arrived, func(left, right simMessage) int {
		return cmp.Or(cmp.Compare(left.due, right.due), cmp.Compare(left.order, right.order))
	})
	for _, message := range arrived {
		message.deliver()
		// Between any two messages, not only once in a while.
		if err := sim.check(); err != nil {
			return err
		}
	}
	return nil
}

func (sim *simulation) breakSomething() {
	names := slices.Sorted(maps.Keys(sim.workers))
	victim := sim.workers[names[sim.random.IntN(len(names))]]
	switch {
	case sim.chance(0.004) && len(names) > 1:
		delete(sim.workers, victim.node.name)
	case sim.chance(0.006) && len(names) < simMaxWorkers:
		sim.addWorker()
	case sim.chance(0.008):
		victim.pausedUntil = sim.real + sim.upTo(3*testTTL)
	case sim.chance(0.004):
		victim.cutUntil = sim.real + sim.upTo(3*testTTL)
	case sim.chance(0.002) && len(names) > 1:
		victim.node.Leave()
	case sim.chance(0.004) && len(sim.coordinators) > 0:
		latest := sim.coordinators[len(sim.coordinators)-1]
		latest.pausedUntil = sim.real + sim.upTo(8*simLead)
	case sim.chance(0.002) && len(sim.coordinators) > 0:
		sim.coordinators = sim.coordinators[:len(sim.coordinators)-1]
	}
}

// elect stands in for the lease on the coordinator's term. A new term starts
// only when the last one has run out by any clock.
func (sim *simulation) elect() {
	if sim.real < sim.leadUntil {
		return
	}
	next := &simCoordinator{term: sim.journal.last.Term + 1, clock: sim.newClock(), writing: map[string]simCommit{}}
	config := Config{Pipelines: sim.pipelines, TTL: testTTL, Allowance: testAllowance, Journal: sim.journal}
	now := next.clock.at(sim.real)
	core, err := Start(config, sim.journal.last, next.term, now, now.Add(simLead))
	if err != nil {
		panic(err) // nobody else writes between reading the record and this
	}
	next.core = core
	if next.term > 1 {
		sim.stats.failovers++
	}
	sim.leadUntil = sim.real + simLead + simLead/8
	sim.coordinators = append(sim.coordinators, next)
}

// coordinate is what the process around a Coordinator does.
func (sim *simulation) coordinate(coordinator *simCoordinator) error {
	now := coordinator.clock.at(sim.real)
	// A commit that was decided on goes out whatever has happened since. It
	// may meet the commit of a newer coordinator.
	for _, pipeline := range sim.names {
		if commit, waiting := coordinator.writing[pipeline]; waiting {
			delete(coordinator.writing, pipeline)
			if err := sim.commit(pipeline, commit); err != nil {
				return err
			}
			if coordinator.core.Close(now, pipeline) != nil {
				break
			}
		}
	}
	if latest := sim.coordinators[len(sim.coordinators)-1]; latest == coordinator && sim.real < sim.leadUntil {
		if coordinator.core.leads(now) == nil {
			coordinator.core.Lead(now.Add(simLead))
			sim.leadUntil = sim.real + simLead + simLead/8
		}
	}
	if err := coordinator.core.Tick(now); err != nil {
		if !errors.Is(err, ErrDeposed) {
			return err
		}
		sim.stats.deposed++
		sim.coordinators = slices.DeleteFunc(sim.coordinators, func(other *simCoordinator) bool { return other == coordinator })
		return nil
	}
	resend := sim.real >= coordinator.nextSend
	if resend {
		coordinator.nextSend = sim.real + simSendEvery
	}
	for _, pipeline := range sim.names {
		epoch := sim.last[pipeline].epoch + 1
		open := coordinator.core.rounds[pipeline]
		if open != nil && open.epoch < epoch {
			// A commit of the coordinator before this one landed after this
			// one had opened the same epoch.
			sim.stats.lateCommits++
			if err := coordinator.core.Close(now, pipeline); err != nil {
				return err
			}
			open = nil
		}
		if open == nil {
			if err := coordinator.core.Begin(now, pipeline, epoch); err != nil {
				if !errors.Is(err, ErrUnsettled) {
					return err
				}
				continue
			}
		}
		if results, complete := coordinator.core.Results(pipeline); complete {
			commit := simCommit{epoch: coordinator.core.rounds[pipeline].epoch}
			for _, result := range results {
				commit.states = append(commit.states, binary.LittleEndian.Uint64(result))
			}
			coordinator.writing[pipeline] = commit
			if sim.faults && sim.chance(0.02) { // the worst moment to stall
				coordinator.pausedUntil = sim.real + sim.upTo(8*simLead)
			}
			continue
		}
		if !resend {
			continue
		}
		for _, work := range coordinator.core.Pending(pipeline) {
			name := work.Owners[work.Slot.Number]
			sim.send(func() {
				if worker := sim.reachable(name); worker != nil {
					sim.take(worker, work)
				}
			})
		}
	}
	return nil
}

// commit writes the record of an epoch, which only one writer can.
func (sim *simulation) commit(pipeline string, commit simCommit) error {
	var encoded []byte
	for _, state := range commit.states {
		encoded = binary.LittleEndian.AppendUint64(encoded, state)
	}
	key := fmt.Sprintf("%s/commits/%020d", pipeline, commit.epoch)
	err := sim.commits.PutIfAbsent(context.Background(), key, bytes.NewReader(encoded))
	if errors.Is(err, storage.ErrExists) {
		sim.stats.repeatedCommits++
		reader, err := sim.commits.Open(context.Background(), key)
		if err != nil {
			return err
		}
		defer reader.Close()
		stored, err := io.ReadAll(reader)
		if err != nil {
			return err
		}
		if !bytes.Equal(stored, encoded) {
			return fmt.Errorf("%s: two coordinators have different results for epoch %d", pipeline, commit.epoch)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if want := sim.last[pipeline].epoch + 1; commit.epoch != want {
		return fmt.Errorf("%s: epoch %d was committed, want %d", pipeline, commit.epoch, want)
	}
	sim.last[pipeline] = commit
	sim.stats.commits++
	sim.trace = mix(append([]uint64{sim.trace, uint64(sim.real), commit.epoch}, commit.states...)...)
	return nil
}

// take starts work on a slot, or ignores work that is old or under way.
func (sim *simulation) take(worker *simWorker, work Work) {
	if token, holds := worker.node.Holds(worker.clock.at(sim.real), work.Slot); !holds || token != work.Token {
		return
	}
	if sim.last[work.Slot.Pipeline].epoch+1 != work.Epoch {
		return // the epoch is committed
	}
	job := worker.jobs[work.Slot]
	if job != nil && !job.work.Attempt.before(work.Attempt) {
		return
	}
	next := &simJob{work: work, received: map[int]uint64{}, before: sim.last[work.Slot.Pipeline].states[work.Slot.Number]}
	if job != nil && job.work.Epoch == work.Epoch {
		sim.stats.restarts++
	}
	if job != nil && job.done && job.work.Token == work.Token && job.work.Epoch+1 == work.Epoch {
		next.before = job.after // still in memory from the last epoch
	}
	worker.jobs[work.Slot] = next
	worker.nextSend = 0
}

func (sim *simulation) work(name WorkerID, worker *simWorker) {
	now := worker.clock.at(sim.real)
	for _, grant := range worker.node.Grants(now) {
		if grant.Stop { // only between epochs, so any job of it is over
			delete(worker.jobs, grant.Slot)
			worker.node.Release(grant.Slot)
			sim.stats.moves++
		}
	}
	if sim.real >= worker.nextBeat {
		worker.nextBeat = sim.real + simBeatEvery
		sim.beat(name, worker)
	}
	resend := sim.real >= worker.nextSend
	if resend {
		worker.nextSend = sim.real + simSendEvery
	}
	for _, slot := range slices.SortedFunc(maps.Keys(worker.jobs), compareSlots) {
		job := worker.jobs[slot]
		if job.done && job.work.Epoch <= sim.last[slot.Pipeline].epoch {
			continue // committed; kept for the state after it
		}
		if resend {
			sim.exchange(worker, job)
		}
		if len(job.received) < len(job.work.Owners) {
			continue
		}
		if job.readyAt == 0 {
			job.readyAt = sim.real + sim.upTo(60*time.Millisecond)
		}
		if sim.real < job.readyAt {
			continue
		}
		if !job.done {
			received := make([]uint64, len(job.received))
			for producer := range received {
				received[producer] = job.received[producer]
			}
			job.done, job.after = true, nextState(job.before, job.work.Epoch, received)
		} else if !resend {
			continue
		}
		// It does not ask again whether it holds the slot. A worker that did
		// could still stall between asking and sending.
		sim.report(worker, job)
	}
}

func (sim *simulation) beat(name WorkerID, worker *simWorker) {
	if sim.real < worker.cutUntil {
		return
	}
	beat := worker.node.Heartbeat(worker.clock.at(sim.real))
	// Every process that thinks it is the coordinator hears it.
	for _, coordinator := range sim.coordinators {
		sim.send(func() {
			if sim.real < coordinator.pausedUntil || !slices.Contains(sim.coordinators, coordinator) {
				return
			}
			reply, err := coordinator.core.Heartbeat(coordinator.clock.at(sim.real), beat)
			if err != nil {
				return
			}
			sim.send(func() {
				if target := sim.reachable(name); target != nil && sim.real >= target.pausedUntil {
					target.node.Receive(target.clock.at(sim.real), reply)
				}
			})
		})
	}
}

// exchange sends a job's rows to every slot of its pipeline.
func (sim *simulation) exchange(worker *simWorker, job *simJob) {
	if sim.real < worker.cutUntil {
		return
	}
	for consumer, owner := range job.work.Owners {
		rows := simRows{slot: Slot{Pipeline: job.work.Slot.Pipeline, Number: consumer}, producer: job.work.Slot.Number,
			attempt: job.work.Attempt, rows: rowsFor(job.before, job.work.Epoch, consumer)}
		sim.send(func() {
			target := sim.reachable(owner)
			if target == nil {
				return
			}
			if waiting := target.jobs[rows.slot]; waiting != nil && waiting.work.Attempt == rows.attempt {
				waiting.received[rows.producer] = rows.rows
			}
		})
	}
}

func (sim *simulation) report(worker *simWorker, job *simJob) {
	if sim.real < worker.cutUntil {
		return
	}
	_, holds := worker.node.Holds(worker.clock.at(sim.real), job.work.Slot)
	report := Report{Slot: job.work.Slot, Epoch: job.work.Epoch, Attempt: job.work.Attempt, Token: job.work.Token,
		Result: binary.LittleEndian.AppendUint64(nil, job.after)}
	for _, coordinator := range sim.coordinators {
		sim.send(func() {
			if sim.real < coordinator.pausedUntil {
				return
			}
			err := coordinator.core.Report(coordinator.clock.at(sim.real), report)
			if errors.Is(err, ErrStale) {
				sim.stats.staleReports++
				if !holds {
					sim.stats.stalledReports++
				}
			}
		})
	}
}

// check asks for the promises that must hold at every moment.
func (sim *simulation) check() error {
	placed := map[Slot]Placement{}
	for _, placement := range sim.journal.last.Slots {
		placed[placement.Slot] = placement
	}
	holders := map[Slot]WorkerID{}
	for name, worker := range sim.workers {
		// A stalled worker counts. It does not know that it stalls.
		for _, grant := range worker.node.Grants(worker.clock.at(sim.real)) {
			if other, held := holders[grant.Slot]; held {
				return fmt.Errorf("%v: both %s and %s hold %v", sim.real, other, name, grant.Slot)
			}
			holders[grant.Slot] = name
			if placement := placed[grant.Slot]; placement.Worker != name || placement.Token != grant.Token {
				return fmt.Errorf("%v: %s holds %v with %v, the last record says %+v", sim.real, name, grant.Slot, grant.Token, placement)
			}
		}
	}
	return nil
}

// settled asks for what must be true once the faults are over.
func (sim *simulation) settled(before map[string]uint64) error {
	owners := map[Slot]WorkerID{}
	for name, worker := range sim.workers {
		for _, grant := range worker.node.Grants(worker.clock.at(sim.real)) {
			owners[grant.Slot] = name
		}
	}
	var staying []WorkerID
	for name, worker := range sim.workers {
		if !worker.node.leaving {
			staying = append(staying, name)
		}
	}
	slices.Sort(staying)
	if problem := unevenness(slotsOf(sim.pipelines), owners, staying); problem != "" {
		return errors.New(problem)
	}
	for _, pipeline := range sim.names {
		last := sim.last[pipeline]
		if last.epoch < before[pipeline]+20 {
			return fmt.Errorf("%s went from epoch %d to %d with nothing in the way", pipeline, before[pipeline], last.epoch)
		}
		if want := reference(len(last.states), last.epoch); !slices.Equal(last.states, want) {
			return fmt.Errorf("%s: wrong state after epoch %d", pipeline, last.epoch)
		}
	}
	return nil
}

func simulate(seed uint64) (*simulation, error) {
	sim := newSimulation(seed)
	if err := sim.run(simFaultTime); err != nil {
		return sim, err
	}
	sim.faults = false
	for _, worker := range sim.workers {
		worker.pausedUntil, worker.cutUntil = 0, 0
	}
	if len(sim.workers) == 0 || !slices.ContainsFunc(slices.Collect(maps.Values(sim.workers)),
		func(worker *simWorker) bool { return !worker.node.leaving }) {
		sim.addWorker()
	}
	before := map[string]uint64{}
	for _, pipeline := range sim.names {
		before[pipeline] = sim.last[pipeline].epoch
	}
	if err := sim.run(simHealTime); err != nil {
		return sim, err
	}
	return sim, sim.settled(before)
}

var simSeeds = flag.Uint64("swarm-seeds", 12, "how many seeds TestSwarmUnderFaults runs")

func TestSwarmUnderFaults(t *testing.T) {
	var stats simStats
	for seed := range *simSeeds {
		sim, err := simulate(seed)
		if err != nil {
			t.Errorf("seed %d: %v", seed, err)
		}
		stats.add(sim.stats)
	}
	t.Logf("%d seeds: %+v", *simSeeds, stats)
	// A fault that never happens proves nothing.
	for name, count := range map[string]int{"moves": stats.moves, "failovers": stats.failovers, "stale reports": stats.staleReports,
		"reports without a lease": stats.stalledReports, "deposed coordinators": stats.deposed,
		"repeated commits": stats.repeatedCommits, "late commits": stats.lateCommits, "restarted epochs": stats.restarts} {
		if count == 0 {
			t.Errorf("the simulation had no %s", name)
		}
	}
}

func TestSimulationRepeats(t *testing.T) {
	first, err := simulate(3)
	if err != nil {
		t.Fatal(err)
	}
	second, err := simulate(3)
	if err != nil {
		t.Fatal(err)
	}
	if first.trace != second.trace || first.sent != second.sent || first.stats != second.stats {
		t.Fatalf("one seed ran in two ways: %+v and %+v", first.stats, second.stats)
	}
}
