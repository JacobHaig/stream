package engine

import (
	"os"
	"strings"
)

// systemIdentity names this boot of the machine and the process id space
// this process is in: the kernel's boot id and the PID namespace. Two
// containers on one machine have the same boot id but other namespaces,
// so a process id of one means nothing in the other. It is empty when
// either cannot be read.
func systemIdentity() string {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	namespace, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(boot)) + " " + namespace
}
