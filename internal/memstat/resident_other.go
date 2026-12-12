//go:build !windows && !linux

package memstat

// Resident has no portable form. On a system without one the report
// falls back to the memory the Go runtime says it has mapped, and says so.
func Resident() (now, peak int64) { return 0, 0 }

// Private has no portable form either.
func Private() (now, peak int64) { return 0, 0 }
