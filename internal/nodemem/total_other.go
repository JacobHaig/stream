//go:build !windows && !linux

package nodemem

// Total has no answer on this system. macOS and the BSDs keep the figure
// behind sysctl, which the standard library does not read portably, and the
// rule of this repo is no C and no third-party module, so the bound falls
// back instead. A node here says what it has with Of, or sets GOMEMLIMIT,
// which Detect prefers anyway.
func Total() (bytes int64, known bool) { return 0, false }
