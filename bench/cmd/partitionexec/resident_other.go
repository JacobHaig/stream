//go:build !darwin && !linux

package main

import "os"

// peakResident returns 0: this system does not say.
func peakResident(*os.ProcessState) int64 { return 0 }

// ownResident returns 0 too, so that no limit stops a trial.
func ownResident() int64 { return 0 }
