//go:build !unix

package engine

// processGone reports false: on this system the engine does not check
// whether a process runs, so a hold left by a stopped process lasts until
// it expires.
func processGone(int) bool { return false }
