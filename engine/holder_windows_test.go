//go:build windows

package engine

import (
	"os"
	"os/exec"
	"testing"
)

// On Windows a process is known by its id and its start time: the same
// id with another start time is a new process, so the holder is gone. An
// ended process is gone, and this process is not.
func TestProcessGoneOnWindows(t *testing.T) {
	started := processStart()
	if started == 0 {
		t.Fatal("processStart gives no start time for this process")
	}
	if processGone(os.Getpid(), started) {
		t.Error("this process is gone, want running")
	}
	if processGone(os.Getpid(), 0) {
		t.Error("this process with no start time is gone, want running")
	}
	if !processGone(os.Getpid(), started+100) {
		t.Error("this process id with another start time is running, want gone: it is a new process")
	}
	child := exec.Command(os.Args[0], "-test.run=^$")
	if err := child.Run(); err != nil {
		t.Fatal(err)
	}
	if !processGone(child.Process.Pid, 0) {
		t.Errorf("the ended child %d is running, want gone", child.Process.Pid)
	}
	if processGone(0, 0) || processGone(-1, started) {
		t.Error("a process id that is not positive is gone, want running")
	}
}

// The machine identity is the host name and the machine GUID.
func TestThisMachineOnWindows(t *testing.T) {
	if systemIdentity() == "" {
		t.Fatal("no machine GUID")
	}
	if thisMachine() == "" {
		t.Fatal("no machine identity")
	}
}
