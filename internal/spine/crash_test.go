package spine

import (
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

// The crash test kills a real process at a random point while it writes
// runs and merges them, then reopens the spine in the parent. What must
// hold afterwards is the plan's check: the load always succeeds, and it
// gives exactly the state of the last epoch that completed.
//
// The child's changes are a deterministic function of its seed, and epoch e
// holds changes [0, e*crashPerEpoch), so the parent can rebuild the state of
// whatever epoch it finds in the manifest and compare entry by entry.
//
// Scope: this is a process crash, not a power cut. The kill is
// TerminateProcess on Windows and SIGKILL elsewhere, so writes that reached
// the operating system survive. Proving durability against a power cut
// needs hardware the repo does not have; what is proved here is that no
// ordering inside the process can leave an unreadable or half-applied
// checkpoint.
const (
	crashEnv      = "STREAM_SPINE_CRASH_CHILD"
	crashDirEnv   = "STREAM_SPINE_CRASH_DIR"
	crashSeedEnv  = "STREAM_SPINE_CRASH_SEED"
	crashPerEpoch = 20000
	crashEpochs   = 40
	crashKeys     = 2000
	crashRows     = 6
	crashGroups   = 256
	crashRounds   = 20
)

var crashOptions = Options{MemBudget: 48 << 10, BlockSize: 1024, Fanout: 3, Groups: crashGroups, KeepManifests: 2}

// TestCrashChild is the child process: it writes until it is killed.
func TestCrashChild(t *testing.T) {
	if os.Getenv(crashEnv) == "" {
		t.Skip("run by TestCrashAndReopen only")
	}
	dir := os.Getenv(crashDirEnv)
	seed, _ := strconv.ParseUint(os.Getenv(crashSeedEnv), 10, 64)
	s, err := Open(dir, crashOptions)
	if err != nil {
		t.Fatalf("child: open: %v", err)
	}
	for e := 1; e <= crashEpochs; e++ {
		for i := (e - 1) * crashPerEpoch; i < e*crashPerEpoch; i++ {
			if err := s.Add(gen(seed, i, crashKeys, crashRows, crashGroups)); err != nil {
				t.Fatalf("child: add: %v", err)
			}
		}
		if err := s.Checkpoint(uint64(e)); err != nil {
			t.Fatalf("child: checkpoint: %v", err)
		}
	}
	s.Close()
}

func TestCrashAndReopen(t *testing.T) {
	if testing.Short() {
		t.Skip("kills twenty processes")
	}
	r := rand.New(rand.NewPCG(99, 7))
	killed := 0
	for round := range crashRounds {
		dir := t.TempDir()
		seed := uint64(round) + 1
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.timeout=240s")
		cmd.Env = append(os.Environ(),
			crashEnv+"=1",
			crashDirEnv+"="+dir,
			crashSeedEnv+"="+strconv.FormatUint(seed, 10),
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("round %d: start the child: %v", round, err)
		}
		time.Sleep(time.Duration(60+r.IntN(900)) * time.Millisecond)
		if err := cmd.Process.Kill(); err == nil {
			killed++
		}
		_ = cmd.Wait()

		s, err := Open(dir, crashOptions)
		if err != nil {
			t.Fatalf("round %d: the spine does not open after a crash: %v", round, err)
		}
		epoch := s.Epoch()
		want := oracle{}
		for i := range int(epoch) * crashPerEpoch {
			want.add(gen(seed, i, crashKeys, crashRows, crashGroups))
		}
		wantEntries(t, scanned(t, s), want.entries(), fmt.Sprintf("round %d, reopened at epoch %d", round, epoch))

		// The spine must still take writes and check point again.
		next := epoch + 1
		for i := int(epoch) * crashPerEpoch; i < int(next)*crashPerEpoch; i++ {
			e := gen(seed, i, crashKeys, crashRows, crashGroups)
			if err := s.Add(e); err != nil {
				t.Fatalf("round %d: add after a crash: %v", round, err)
			}
			want.add(e)
		}
		if err := s.Checkpoint(next); err != nil {
			t.Fatalf("round %d: checkpoint after a crash: %v", round, err)
		}
		wantEntries(t, scanned(t, s), want.entries(), fmt.Sprintf("round %d, one epoch after the crash", round))
		s.Close()
	}
	if killed == 0 {
		t.Fatal("no child was killed; the test proved nothing")
	}
	t.Logf("killed %d of %d children", killed, crashRounds)
}
