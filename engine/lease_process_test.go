package engine

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const leaseHolderEnv = "STREAM_LEASE_HOLDER_CHECKPOINTS"

// TestLeaseHolderChild is the child process of
// TestHoldOfAKilledProcessIsFreeAtOnce: it takes the lease on the
// checkpoints it is given, for an hour, says so, and waits to be killed.
func TestLeaseHolderChild(t *testing.T) {
	location := os.Getenv(leaseHolderEnv)
	if location == "" {
		t.Skip("run by TestHoldOfAKilledProcessIsFreeAtOnce only")
	}
	hold, err := acquireLease(t.Context(), openRoot(t, location), location, time.Hour, thisProcess)
	if err != nil {
		t.Fatalf("child: take the lease: %v", err)
	}
	hold.keep(func(error) {})
	fmt.Printf("held generation %d\n", hold.generation)
	time.Sleep(10 * time.Minute)
}

// TestHoldOfAKilledProcessIsFreeAtOnce kills a process that holds the
// checkpoints, as SIGKILL or a crash does: it never lets go. An engine on
// the same machine finds that the holder's process is gone and takes the
// checkpoints at once, without waiting for the hold to expire. The same
// record with another machine in it, or with no machine, as an older
// engine writes it, still holds until it expires.
func TestHoldOfAKilledProcessIsFreeAtOnce(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the engine does not check processes on Windows")
	}
	if thisMachine() == "" {
		t.Skip("this machine has no identity the lease can use")
	}
	dir := t.TempDir()
	lake := &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), ckpt: filepath.Join(dir, "ckpt")}
	lake.drop(`{"id":1,"amount":10}`)
	if err := os.MkdirAll(lake.ckpt, 0o755); err != nil {
		t.Fatal(err)
	}

	child := exec.Command(os.Args[0], "-test.run=^TestLeaseHolderChild$", "-test.timeout=15m")
	child.Env = append(os.Environ(), leaseHolderEnv+"="+lake.ckpt)
	output, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	killed := false
	t.Cleanup(func() {
		if !killed {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	})
	held := make(chan error, 1)
	go func() {
		lines := bufio.NewScanner(output)
		for lines.Scan() {
			if strings.HasPrefix(lines.Text(), "held generation") {
				held <- nil
				break
			}
		}
		held <- errors.New("the child ended before it took the lease")
		for lines.Scan() { // keep the pipe drained
		}
	}()
	select {
	case err := <-held:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Minute):
		t.Fatal("the child did not take the lease in a minute")
	}

	if err := runLeaseOnce(lake, withLeaseTTL(time.Hour)); !errors.Is(err, ErrCheckpointsInUse) {
		t.Fatalf("Run while a live process holds the checkpoints: %v, want ErrCheckpointsInUse", err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	killed = true

	root := openRoot(t, lake.ckpt)
	generation, record, found, err := readLatestLease(t.Context(), root)
	if err != nil || !found || record.PID != child.Process.Pid || record.Machine != thisMachine() || record.Expires.Before(time.Now().Add(30*time.Minute)) {
		t.Fatalf("the killed child's hold: %+v, found %v, %v", record, found, err)
	}
	for _, other := range []struct{ name, machine string }{
		{"another machine", "another-host boot 00"},
		{"no machine", ""},
	} {
		changed := record
		changed.Machine = other.machine
		if err := writeLease(t.Context(), root.Put, generation, changed); err != nil {
			t.Fatal(err)
		}
		if err := runLeaseOnce(lake, withLeaseTTL(time.Hour)); !errors.Is(err, ErrCheckpointsInUse) {
			t.Fatalf("Run while %s holds the checkpoints: %v, want ErrCheckpointsInUse", other.name, err)
		}
	}
	if err := writeLease(t.Context(), root.Put, generation, record); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	if err := runLeaseOnce(lake, withLeaseTTL(time.Hour)); err != nil {
		t.Fatalf("Run after the holder was killed: %v", err)
	}
	if took := time.Since(started); took > 30*time.Second {
		t.Fatalf("the run took %v: it waited for the hold to expire", took)
	}
	sameAs(t, lake, tiersAt(""), "bronze", "silver")
}

// A record whose process id runs on this machine, here this very
// process under another process id of the lease, is not gone.
func TestHolderGoneNeedsAStoppedProcess(t *testing.T) {
	machine := thisMachine()
	if machine == "" || runtime.GOOS == "windows" {
		t.Skip("this machine has no identity the lease can use")
	}
	for _, test := range []struct {
		name   string
		record leaseRecord
		gone   bool
	}{
		{"this process", leaseRecord{Machine: machine, PID: os.Getpid()}, false},
		{"the parent process", leaseRecord{Machine: machine, PID: os.Getppid()}, false},
		{"no process id", leaseRecord{Machine: machine}, false},
		{"another machine", leaseRecord{Machine: machine + "x", PID: 1 << 30}, false},
		{"no machine", leaseRecord{PID: 1 << 30}, false},
	} {
		if got := holderGone(test.record); got != test.gone {
			t.Errorf("%s: gone = %v, want %v", test.name, got, test.gone)
		}
	}
}
