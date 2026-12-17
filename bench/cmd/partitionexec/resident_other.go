//go:build !darwin && !linux

package main

import "os"

// peakResident returns 0: this system does not say.
func peakResident(*os.ProcessState) int64 { return 0 }
