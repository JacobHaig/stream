package nodemem

import "os"

// Total returns the machine's physical memory, from the MemTotal line of
// /proc/meminfo. It reports known as false when the file cannot be read or
// has no MemTotal line this package understands.
//
// This is the memory of the machine, not of a container: a cgroup limit does
// not show up here. Under a container, set GOMEMLIMIT, which Detect prefers
// anyway, and the bound follows the limit instead of the host.
func Total() (bytes int64, known bool) {
	meminfo, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	return parseMemTotal(string(meminfo))
}
