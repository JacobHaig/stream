//go:build !darwin

package engine

import (
	"os"
	"sync"
)

// thisMachine names this machine for the lease records: its host name,
// this boot of it, and on Linux the PID namespace. Two machines with one
// host name differ in their boots, and a reboot ends every process of the
// boot before it. On Windows it is the host name and the machine GUID,
// and the start time in the record stands in for the boot. It is empty
// when a part cannot be read.
var thisMachine = sync.OnceValue(func() string {
	host, err := os.Hostname()
	system := systemIdentity()
	if err != nil || host == "" || system == "" {
		return ""
	}
	return host + " " + system
})
