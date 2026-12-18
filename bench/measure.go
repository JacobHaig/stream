package bench

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/processtime"
)

// Measure is what one measured step cost.
type Measure struct {
	Wall         time.Duration
	CPU          time.Duration // user + system time of the process
	AllocBytes   uint64        // bytes allocated
	AllocObjects uint64        // objects allocated
	PeakHeap     uint64        // highest heap in use (objects), sampled every 2 ms
	GCs          uint64
}

// Add sums two measures; PeakHeap is the larger one.
func (m Measure) Add(o Measure) Measure {
	return Measure{Wall: m.Wall + o.Wall, CPU: m.CPU + o.CPU, AllocBytes: m.AllocBytes + o.AllocBytes,
		AllocObjects: m.AllocObjects + o.AllocObjects, PeakHeap: max(m.PeakHeap, o.PeakHeap), GCs: m.GCs + o.GCs}
}

var metricNames = []string{
	"/gc/heap/allocs:bytes",
	"/gc/heap/allocs:objects",
	"/memory/classes/heap/objects:bytes",
	"/gc/cycles/total:gc-cycles",
}

func readMetrics() []metrics.Sample {
	s := make([]metrics.Sample, len(metricNames))
	for i, n := range metricNames {
		s[i].Name = n
	}
	metrics.Read(s)
	return s
}

// Run measures f. It collects garbage first, so PeakHeap starts from the
// live heap of what came before (the data generator keeps nothing).
func Run(f func() error) (Measure, error) {
	runtime.GC()
	before := readMetrics()
	peak := before[2].Value.Uint64()
	done := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	wg.Go(func() {
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		s := []metrics.Sample{{Name: metricNames[2]}}
		for {
			select {
			case <-done:
				return
			case <-t.C:
				metrics.Read(s)
				mu.Lock()
				peak = max(peak, s[0].Value.Uint64())
				mu.Unlock()
			}
		}
	})
	cpu0, t0 := CPUTime(), time.Now()
	err := f()
	wall, cpu := time.Since(t0), CPUTime()-cpu0
	close(done)
	wg.Wait()
	after := readMetrics()
	mu.Lock()
	defer mu.Unlock()
	return Measure{
		Wall:         wall,
		CPU:          cpu,
		AllocBytes:   after[0].Value.Uint64() - before[0].Value.Uint64(),
		AllocObjects: after[1].Value.Uint64() - before[1].Value.Uint64(),
		PeakHeap:     max(peak, after[2].Value.Uint64()),
		GCs:          after[3].Value.Uint64() - before[3].Value.Uint64(),
	}, err
}

var quiet = slog.New(slog.DiscardHandler)

// RunOnce runs p once with a new engine, as `stream run --once` would: the
// engine compiles p, restores the last state from the checkpoints and
// processes all new data.
func RunOnce(ctx context.Context, p engine.Pipeline, t Target) error {
	opts := []engine.Option{engine.Checkpoints(t.Checkpoints), engine.Logger(quiet), engine.Retries(0)}
	if t.MemoryLimit > 0 {
		opts = append(opts, engine.MemoryLimit(t.MemoryLimit), engine.StateOnDisk(t.State))
	}
	e := engine.New(opts...)
	if err := e.Add(p, engine.Triggered()); err != nil {
		return err
	}
	if err := e.Run(ctx); err != nil {
		return err
	}
	for _, s := range e.Status() {
		if s.LastError != nil {
			return s.LastError
		}
	}
	return nil
}

// Warm is an engine that keeps running a pipeline continuously, with its
// state in memory, so that an update costs only the new data.
type Warm struct {
	e      *engine.Engine
	cancel context.CancelFunc
	done   chan error
	last   atomic.Int64 // duration of the last committed epoch, in ns
}

// StartWarm starts p with a Continuous trigger and waits until it has
// caught up with the data already there.
func StartWarm(ctx context.Context, p engine.Pipeline, t Target, interval time.Duration) (*Warm, error) {
	w := &Warm{done: make(chan error, 1)}
	// The epoch's own duration: the sum of its stages, from planning to
	// its commit.
	onEvent := func(ev engine.Event) {
		if ev.Type != engine.EventEpochCommitted {
			return
		}
		var us int64
		for _, st := range ev.Stages {
			us += st.DurationUS
		}
		w.last.Store(us * int64(time.Microsecond))
	}
	e := engine.New(engine.Checkpoints(t.Checkpoints), engine.Logger(quiet), engine.Retries(0), engine.OnEvent(onEvent))
	if err := e.Add(p, engine.Continuous(interval)); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	w.e, w.cancel = e, cancel
	go func() { w.done <- e.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Minute)
	for {
		s := e.Status()[0]
		if s.State == engine.StateIdle {
			return w, nil
		}
		if s.State == engine.StateFailed {
			w.Stop()
			return nil, s.LastError
		}
		if time.Now().After(deadline) {
			w.Stop()
			return nil, errors.New("warm engine did not become idle")
		}
		time.Sleep(time.Millisecond)
	}
}

// Epochs is the number of epochs the warm engine committed.
func (w *Warm) Epochs() int64 { return w.e.Status()[0].Epochs }

// WaitEpoch waits until the engine has committed more than n epochs.
func (w *Warm) WaitEpoch(n int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		s := w.e.Status()[0]
		if s.Epochs > n {
			return nil
		}
		if s.State == engine.StateFailed {
			return s.LastError
		}
		if time.Now().After(deadline) {
			return errors.New("timed out waiting for an epoch")
		}
		time.Sleep(200 * time.Microsecond)
	}
}

// LastEpoch returns how long the last committed epoch took, as the engine
// measured its stages (planning to commit), or 0.
func (w *Warm) LastEpoch() time.Duration { return time.Duration(w.last.Load()) }

// Stop stops the warm engine.
func (w *Warm) Stop() error {
	w.cancel()
	err := <-w.done
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// LastCommit returns the last committed epoch event of a run.
func LastCommit(ctx context.Context, t Target, pipeline string) (engine.Event, error) {
	evs, err := engine.ReadEvents(ctx, t.Checkpoints, pipeline)
	if err != nil {
		return engine.Event{}, err
	}
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Type == engine.EventEpochCommitted {
			return evs[i], nil
		}
	}
	return engine.Event{}, errors.New("no committed epoch")
}

// RowsWritten maps each table to the number of changes the event wrote.
func RowsWritten(ev engine.Event) map[string]int {
	m := map[string]int{}
	for _, te := range ev.Tables {
		m[te.Name] = te.Rows
	}
	return m
}

// StateBytes is the size of the operator state of a pipeline as of its
// latest epoch (engine.StateSize: a full snapshot per node plus the deltas
// written since), and TableBytes the size of a folder (the stored tables).
func StateBytes(t Target, pipeline string) int64 {
	n, err := engine.StateSize(context.Background(), t.Checkpoints, pipeline)
	if err != nil {
		return 0
	}
	return n
}

// DirBytes is the total size of the files under dir.
func DirBytes(dir string) int64 {
	var n int64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}

// LoadAverage returns the 1, 5 and 15 minute load averages as text, or ""
// when the system does not say.
func LoadAverage() string {
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		f := strings.Fields(string(b))
		if len(f) >= 3 {
			return strings.Join(f[:3], " ")
		}
	}
	if out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output(); err == nil {
		return strings.Trim(strings.TrimSpace(string(out)), "{} ")
	}
	return ""
}

// CPUModel names the processor, or returns "".
func CPUModel() string {
	if out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
		return strings.TrimSpace(string(out))
	}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for line := range strings.SplitSeq(string(b), "\n") {
			if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == "model name" {
				return strings.TrimSpace(v)
			}
		}
	}
	// Windows keeps the name in the registry.
	if out, err := exec.Command("reg", "query", `HKLM\HARDWARE\DESCRIPTION\System\CentralProcessor\0`, "/v", "ProcessorNameString").Output(); err == nil {
		if _, v, ok := strings.Cut(string(out), "REG_SZ"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// CPUTime is the user and system CPU time this process has used so far.
func CPUTime() time.Duration { return processtime.CPU() }
