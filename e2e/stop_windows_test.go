//go:build windows

package e2e

import (
	"os"
	"os/exec"
	"syscall"
)

// Windows has no SIGTERM. The way to ask a console program to stop is a
// Ctrl-Break event, which Go delivers to the program as os.Interrupt, the
// signal stream serve stops on. The event goes to a process group, so the
// child runs in a new group of its own: the test is not stopped with it.

var generateConsoleCtrlEvent = syscall.NewLazyDLL("kernel32.dll").NewProc("GenerateConsoleCtrlEvent")

// newGroup makes cmd start in a process group of its own.
func newGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

// terminate asks the process to stop, as SIGTERM does on Unix.
func terminate(p *os.Process) error {
	if err := generateConsoleCtrlEvent.Find(); err != nil {
		return err
	}
	if r, _, err := generateConsoleCtrlEvent.Call(syscall.CTRL_BREAK_EVENT, uintptr(p.Pid)); r == 0 {
		return err
	}
	return nil
}
