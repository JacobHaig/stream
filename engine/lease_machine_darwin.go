package engine

import (
	"sync"
	"syscall"
)

// The host name can change with the network and kern.boottime with
// clock corrections. The boot session UUID names this Mac for one boot,
// even if either changes between the holder and its replacement.
var thisMachine = sync.OnceValue(func() string {
	session, err := syscall.Sysctl("kern.bootsessionuuid")
	if err != nil || session == "" || session == "00000000-0000-0000-0000-000000000000" {
		return ""
	}
	return "darwin " + session
})
