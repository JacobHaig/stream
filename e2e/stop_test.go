package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// These tests stop `stream run` and `stream serve` with a signal while an
// epoch runs. On the first signal the epoch must finish and be committed,
// and the next start must have nothing to replay. A second signal ends the
// process at once, and the next start replays the epoch that was cut.

const viewFiles, viewsPerFile = 200, 1000

// dropViews puts enough page views into the project that the first epoch
// takes a while, and the users they refer to. Every row has its own seq,
// so a row written twice shows in bronze.
func dropViews(t *testing.T, proj project) {
	t.Helper()
	for file := range viewFiles {
		var text strings.Builder
		for index := range viewsPerFile {
			number := file*viewsPerFile + index
			fmt.Fprintf(&text, `{"user_id":%d,"page":"/p%d","day":"2026-12-%02d","seq":%d}`+"\n", number%7, number%13, 1+number%5, number)
		}
		proj.drop(t, fmt.Sprintf("page_views/part-%04d.jsonl", file), text.String())
	}
	var users strings.Builder
	users.WriteString("id,name,country,op,seq\n")
	for id := range 7 {
		fmt.Fprintf(&users, "%d,u%d,c%d,upsert,1\n", id, id, id%3)
	}
	proj.drop(t, "users/users.csv", users.String())
}

func (proj project) checkpoints() string { return filepath.Join(proj.lake(), "_checkpoints") }

// epochFile returns the path of the offset record ("offsets") or the commit
// record ("commits") of an epoch of the medallion pipeline.
func (proj project) epochFile(kind string, epoch uint64) string {
	return filepath.Join(proj.checkpoints(), pipeline, kind, fmt.Sprintf("%020d.json", epoch))
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// waitMidEpoch waits until the first epoch is planned and not committed,
// and fails if it was committed before the test saw it run.
func waitMidEpoch(t *testing.T, proj project, done <-chan struct{}) {
	t.Helper()
	deadline := time.Now().Add(120 * time.Second)
	for !exists(proj.epochFile("offsets", 1)) {
		select {
		case <-done:
			t.Fatal("the process ended before it planned an epoch")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("no epoch was planned within 120s")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if exists(proj.epochFile("commits", 1)) {
		t.Fatal("the first epoch was committed before the test saw it run: make the input larger")
	}
}

// events reads the event log of the medallion pipeline.
func (proj project) events(t *testing.T) []engine.Event {
	t.Helper()
	events, err := engine.ReadEvents(t.Context(), proj.checkpoints(), pipeline)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func replays(events []engine.Event) bool {
	return slices.ContainsFunc(events, func(event engine.Event) bool {
		return event.Type == engine.EventRecovered && strings.Contains(event.Message, "replaying")
	})
}

// checkBronze checks that every page view is in bronze once.
func checkBronze(t *testing.T, proj project) {
	t.Helper()
	bronze := tableRows(t, filepath.Join(proj.lake(), "page_views_raw"))
	distinct := len(slices.Compact(slices.Clone(bronze)))
	if len(bronze) != viewFiles*viewsPerFile || distinct != len(bronze) {
		t.Errorf("bronze has %d rows (%d distinct), want %d distinct", len(bronze), distinct, viewFiles*viewsPerFile)
	}
}

// runProc is a `stream run` child process.
type runProc struct {
	cmd  *exec.Cmd
	out  *lockedBuffer
	done chan struct{}
	err  error
}

type lockedBuffer struct {
	lock sync.Mutex
	text bytes.Buffer
}

func (buffer *lockedBuffer) Write(data []byte) (int, error) {
	buffer.lock.Lock()
	defer buffer.lock.Unlock()
	return buffer.text.Write(data)
}

func (buffer *lockedBuffer) String() string {
	buffer.lock.Lock()
	defer buffer.lock.Unlock()
	return buffer.text.String()
}

func startRun(t *testing.T, proj project, args ...string) *runProc {
	t.Helper()
	cmd := exec.Command(streamBinary(t), append([]string{"run", proj.dir}, args...)...)
	cmd.Dir = proj.dir
	newGroup(cmd)
	proc := &runProc{cmd: cmd, out: &lockedBuffer{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = proc.out, proc.out
	must(t, cmd.Start())
	go func() {
		proc.err = cmd.Wait()
		close(proc.done)
	}()
	t.Cleanup(func() {
		select {
		case <-proc.done:
		default:
			cmd.Process.Kill()
			<-proc.done
		}
		if t.Failed() {
			t.Logf("stream run output (pid %d):\n%s", cmd.Process.Pid, proc.out.String())
		}
	})
	return proc
}

// wait waits for the process to end and returns its exit status, -1 if a
// signal ended it.
func (proc *runProc) wait(t *testing.T, within time.Duration) int {
	t.Helper()
	select {
	case <-proc.done:
	case <-time.After(within):
		t.Fatalf("stream run did not exit within %v", within)
	}
	var exitErr *exec.ExitError
	switch {
	case proc.err == nil:
		return 0
	case errors.As(proc.err, &exitErr):
		return exitErr.ExitCode()
	}
	t.Fatalf("stream run: %v", proc.err)
	return 0
}

// TestRunSignalFinishesTheEpoch: SIGTERM in the middle of the first epoch
// of `stream run`. The epoch finishes and is committed, stream exits 0, and
// the next run has nothing to replay.
func TestRunSignalFinishesTheEpoch(t *testing.T) {
	streamBinary(t)
	proj := newProject(t, "")
	dropViews(t, proj)
	proc := startRun(t, proj, "--continuous=1h")
	waitMidEpoch(t, proj, proc.done)
	signaled := time.Now()
	must(t, terminate(proc.cmd.Process))
	if code := proc.wait(t, 5*time.Minute); code != 0 {
		t.Fatalf("stream run exited with status %d after SIGTERM, want 0", code)
	}
	t.Logf("exited 0 %v after SIGTERM", time.Since(signaled).Round(time.Millisecond))
	if out := proc.out.String(); !strings.Contains(out, "stopping") {
		t.Errorf("stream run did not say that it stops:\n%s", out)
	}
	if !exists(proj.epochFile("commits", 1)) {
		t.Fatal("the epoch in progress at SIGTERM was not committed")
	}
	if exists(proj.epochFile("offsets", 2)) {
		t.Error("stream run planned another epoch after SIGTERM")
	}
	events := proj.events(t)
	if !slices.ContainsFunc(events, func(event engine.Event) bool { return event.Type == engine.EventRunStopped }) {
		t.Error("the event log has no run_stopped event")
	}

	again := startRun(t, proj, "--once")
	if code := again.wait(t, 5*time.Minute); code != 0 {
		t.Fatalf("stream run --once after the stop: status %d", code)
	}
	if replays(proj.events(t)) {
		t.Error("the run after SIGTERM replayed an epoch")
	}
	checkBronze(t, proj)
}

// TestRunSecondSignalQuitsAtOnce: a second signal ends `stream run` at
// once, in the middle of the epoch. The next run replays the epoch, and
// every row is in the tables once.
func TestRunSecondSignalQuitsAtOnce(t *testing.T) {
	streamBinary(t)
	proj := newProject(t, "")
	dropViews(t, proj)
	proc := startRun(t, proj, "--once")
	waitMidEpoch(t, proj, proc.done)
	must(t, terminate(proc.cmd.Process))
	// Wait until the first signal was handled: it prints a line.
	deadline := time.Now().Add(30 * time.Second)
	for !strings.Contains(proc.out.String(), "stopping") {
		if time.Now().After(deadline) {
			t.Fatal("stream run did not say that it stops")
		}
		time.Sleep(2 * time.Millisecond)
	}
	cut := !exists(proj.epochFile("commits", 1))
	if err := terminate(proc.cmd.Process); err != nil && cut {
		t.Fatalf("second signal: %v", err)
	}
	code := proc.wait(t, 30*time.Second)
	t.Logf("exit status %d after the second signal; the epoch was cut: %v", code, cut)
	cut = cut && !exists(proj.epochFile("commits", 1))
	if cut && code == 0 {
		t.Error("stream run exited 0 although the second signal cut the epoch")
	}

	// The killed process could not let go of the checkpoints, but it ran
	// on this machine and is gone, so the next run takes them at once.
	again := startRun(t, proj, "--once")
	if code := again.wait(t, 5*time.Minute); code != 0 {
		t.Fatalf("stream run --once after the second signal: status %d\n%s", code, again.out.String())
	}
	if cut && !replays(proj.events(t)) {
		t.Error("the epoch the second signal cut was not replayed")
	}
	checkBronze(t, proj)
}

// TestServeShutdownGrace: with a shutdown grace of 0, SIGTERM in the
// middle of the first epoch cuts it at once. serve still exits 0, and the
// next start replays the epoch, so every row is in the tables once. The
// grace comes from server.shutdown_grace, and --shutdown-grace wins over
// it.
func TestServeShutdownGrace(t *testing.T) {
	streamBinary(t)
	for _, setting := range []struct {
		name, yaml string
		flags      []string
	}{
		{"key", "server: { shutdown_grace: 0 }\n", nil},
		{"flag", "server: { shutdown_grace: 1h }\n", []string{"--shutdown-grace", "0s"}},
	} {
		t.Run(setting.name, func(t *testing.T) {
			proj := newProject(t, setting.yaml)
			dropViews(t, proj)
			proc := startServeWith(t, proj, "", setting.flags)
			waitMidEpoch(t, proj, proc.done)
			proc.stopClean(t)
			if exists(proj.epochFile("commits", 1)) {
				t.Fatal("the epoch in progress at SIGTERM was committed: the grace of 0 did not cut it")
			}
			again := startServe(t, proj, "")
			again.waitFor(t, 120*time.Second, "the restarted service to process every file", func() (bool, string) { return again.settled(t) })
			again.stopClean(t)
			if !replays(proj.events(t)) {
				t.Error("the start after the cut did not replay the epoch")
			}
			checkBronze(t, proj)
		})
	}
}

// TestServeSignalFinishesTheEpoch: SIGTERM in the middle of the first
// epoch of `stream serve`. The epoch finishes and is committed within the
// shutdown grace, serve exits 0, and the next start has nothing to replay.
func TestServeSignalFinishesTheEpoch(t *testing.T) {
	streamBinary(t)
	proj := newProject(t, "")
	dropViews(t, proj)
	proc := startServe(t, proj, "")
	waitMidEpoch(t, proj, proc.done)
	signaled := time.Now()
	proc.stopClean(t)
	took := time.Since(signaled)
	t.Logf("exited 0 %v after SIGTERM", took.Round(time.Millisecond))
	if !exists(proj.epochFile("commits", 1)) {
		if took > 9*time.Second {
			t.Skipf("the epoch took longer than the shutdown grace (%v), so it was cut; this machine is too slow for the test", took)
		}
		t.Fatal("the epoch in progress at SIGTERM was not committed")
	}

	again := startServe(t, proj, "")
	again.waitFor(t, 120*time.Second, "the restarted service to process every file", func() (bool, string) { return again.settled(t) })
	again.stopClean(t)
	if replays(proj.events(t)) {
		t.Error("the start after SIGTERM replayed an epoch")
	}
	checkBronze(t, proj)
}
