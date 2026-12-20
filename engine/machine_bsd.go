//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package engine

import (
	"encoding/hex"
	"syscall"
)

// systemIdentity names this boot of the machine by its boot time. These
// systems have no PID namespaces. It is empty when the time cannot be
// read.
func systemIdentity() string {
	boot, err := syscall.Sysctl("kern.boottime")
	if err != nil || boot == "" {
		return ""
	}
	return "boot " + hex.EncodeToString([]byte(boot))
}
