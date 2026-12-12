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

// Private returns the current and peak memory this process has committed
// for itself, and 0, 0 where the system cannot say.
//
// It is the figure to judge a memory budget against. A working set holds
// the file pages the system is keeping for the process as well as its own
// memory, so a program that reads a large file off disk shows a working
// set that grew by the reading even though it is holding nothing more:
// those pages are the system's to take back at any moment. Committed
// memory is what the process would still need if the system took them.
func Private() (now, peak int64) {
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
	return int64(counters.pagefileUsage), int64(counters.peakPagefileUsage)
}
