//go:build windows

package engine

import (
	"syscall"
	"unsafe"
)

// systemIdentity names this Windows installation by its machine GUID,
// which Windows makes when it is installed. Windows has no boot id that
// the standard library can read, so the lease records the start time of
// the holding process instead (processStart): a process of an earlier
// boot cannot have the same id and the same start time as one of this
// boot. It is empty when the GUID cannot be read.
func systemIdentity() string {
	path, err := syscall.UTF16PtrFromString(`SOFTWARE\Microsoft\Cryptography`)
	if err != nil {
		return ""
	}
	var key syscall.Handle
	// KEY_WOW64_64KEY: a 32-bit build reads the same value as a 64-bit one.
	if err := syscall.RegOpenKeyEx(syscall.HKEY_LOCAL_MACHINE, path, 0, syscall.KEY_READ|syscall.KEY_WOW64_64KEY, &key); err != nil {
		return ""
	}
	defer syscall.RegCloseKey(key)
	name, err := syscall.UTF16PtrFromString("MachineGuid")
	if err != nil {
		return ""
	}
	var kind uint32
	buffer := make([]uint16, 128)
	size := uint32(len(buffer) * 2)
	if err := syscall.RegQueryValueEx(key, name, nil, &kind, (*byte)(unsafe.Pointer(&buffer[0])), &size); err != nil || kind != syscall.REG_SZ {
		return ""
	}
	guid := syscall.UTF16ToString(buffer[:size/2])
	if guid == "" {
		return ""
	}
	return "machine " + guid
}
