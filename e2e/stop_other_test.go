//go:build !windows

package e2e

import (
	"os"
	"os/exec"
	"syscall"
)

// newGroup does nothing on Unix: SIGTERM goes to one process.
func newGroup(*exec.Cmd) {}

// terminate sends SIGTERM.
func terminate(p *os.Process) error { return p.Signal(syscall.SIGTERM) }
