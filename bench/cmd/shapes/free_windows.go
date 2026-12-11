package main

import (
	"syscall"
	"unsafe"
)

// freeBytes returns the free space of the disk that holds dir.
func freeBytes(dir string) (int64, bool) {
	widePath, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		return 0, false
	}
	var free uint64
	proc := syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW")
	if result, _, _ := proc.Call(uintptr(unsafe.Pointer(widePath)), uintptr(unsafe.Pointer(&free)), 0, 0); result == 0 {
		return 0, false
	}
	return int64(free), true
}
