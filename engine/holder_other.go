//go:build !unix && !windows

package engine

// processGone reports false: on this system the engine does not check
// whether a process runs, so a hold left by a stopped process lasts until
// it expires.
func processGone(int, int64) bool { return false }

// processStart is 0: on this system the engine does not record when a
// process started.
func processStart() int64 { return 0 }
