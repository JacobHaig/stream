package nodemem

import (
	"math"
	"syscall"
	"unsafe"
)

// memoryStatus mirrors the Win32 MEMORYSTATUSEX structure. The first field
// carries the size of the structure, which is how the call knows which
// version of it the caller was built against.
type memoryStatus struct {
	length               uint32
	memoryLoad           uint32
	totalPhys            uint64
	availPhys            uint64
	totalPageFile        uint64
	availPageFile        uint64
	totalVirtual         uint64
	availVirtual         uint64
	availExtendedVirtual uint64
}

var globalMemoryStatusEx = syscall.NewLazyDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

// Total returns the machine's physical memory, from GlobalMemoryStatusEx in
// kernel32. It reports known as false when the call does not answer, and
// never panics: the procedure is looked up before it is called, so a system
// without it falls back rather than failing.
func Total() (bytes int64, known bool) {
	if err := globalMemoryStatusEx.Find(); err != nil {
		return 0, false
	}
	var status memoryStatus
	status.length = uint32(unsafe.Sizeof(status))
	called, _, _ := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status)))
	if called == 0 {
		return 0, false
	}
	if status.totalPhys > math.MaxInt64 {
		return 0, false
	}
	return int64(status.totalPhys), true
}
