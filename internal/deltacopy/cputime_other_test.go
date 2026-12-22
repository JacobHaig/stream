//go:build !unix

package deltacopy

import "time"

// processCPU is not measured here.
func processCPU() time.Duration { return 0 }
