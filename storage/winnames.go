package storage

import (
	"strconv"
	"strings"
	"unicode/utf16"
)

// windowsNameProblem says why seg cannot be a file or directory name on
// Windows, or returns "" if it can. The local backend applies it on Windows
// only; it is here, without a build tag, so its tests run on every system.
//
// Windows does not allow the characters < > : " | ? * or control characters
// in a name, drops a trailing dot or space (so "a." and "a" would be the
// same file), and keeps the names of devices such as CON and NUL, with or
// without an extension. NTFS allows at most 255 UTF-16 code units in a name.
func windowsNameProblem(seg string) string {
	n := 0 // the length in UTF-16 code units
	for _, r := range seg {
		n += utf16.RuneLen(r)
		switch {
		case r < 0x20:
			return "contains a control character, which Windows does not allow in a file name"
		case strings.ContainsRune(`<>:"|?*`, r):
			return "contains " + string(r) + ", which Windows does not allow in a file name"
		}
	}
	if n > 255 {
		return "a segment is too long for the local file system (Windows allows 255 UTF-16 code units, this one has " + strconv.Itoa(n) + ")"
	}
	if last := seg[len(seg)-1]; last == '.' || last == ' ' {
		return "a segment ends with a dot or a space, which Windows removes from file names"
	}
	base, _, _ := strings.Cut(seg, ".")
	base = strings.TrimRight(base, " ")
	if windowsDevice(base) {
		return "a segment is the device name " + base + ", which Windows reserves"
	}
	return ""
}

// windowsDevice reports whether name, without its extension, is a device
// name that Windows reserves in every folder: CON, PRN, AUX, NUL, CONIN$,
// CONOUT$, and COM or LPT followed by a digit or a superscript ¹ ² ³.
func windowsDevice(name string) bool {
	switch strings.ToUpper(name) {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	if len(name) < 4 {
		return false
	}
	switch strings.ToUpper(name[:3]) {
	case "COM", "LPT":
		switch name[3:] {
		case "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³":
			return true
		}
	}
	return false
}
