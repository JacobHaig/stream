package memstat

import (
	"syscall"
	"unsafe"
)

type processMemoryCounters struct {
	structSize                 uint32
	pageFaultCount             uint32
	peakWorkingSetSize         uintptr
	workingSetSize             uintptr
	quotaPeakPagedPoolUsage    uintptr
	quotaPagedPoolUsage        uintptr
	quotaPeakNonPagedPoolUsage uintptr
	quotaNonPagedPoolUsage     uintptr
	pagefileUsage              uintptr
	peakPagefileUsage          uintptr
}

var getProcessMemoryInfo = syscall.NewLazyDLL("psapi.dll").NewProc("GetProcessMemoryInfo")

// Resident returns the current and peak resident set of this process,
// both 0 where the system has no portable way to read them.
func Resident() (now, peak int64) {
	var counters processMemoryCounters
	counters.structSize = uint32(unsafe.Sizeof(counters))
	handle, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, 0
	}
	called, _, _ := getProcessMemoryInfo.Call(uintptr(handle), uintptr(unsafe.Pointer(&counters)), uintptr(counters.structSize))
	if called == 0 {
		return 0, 0
	}
	return int64(counters.workingSetSize), int64(counters.peakWorkingSetSize)
}
