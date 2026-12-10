package main

import (
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// On Windows, Go's monotonic clock moves only at each timer interrupt
// (about every 0.5 ms, up to 15.6 ms), so a point lookup that takes two
// microseconds measures as zero and the percentiles become a picture of
// the clock. The performance counter counts in steps of about 100 ns.
// This is the same workaround internal/dataflow already uses; it is
// duplicated here because a command must not import that package.
var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	qpc      = kernel32.NewProc("QueryPerformanceCounter")
	qpf      = kernel32.NewProc("QueryPerformanceFrequency")

	counterFreq = sync.OnceValue(func() int64 {
		if qpc.Find() != nil || qpf.Find() != nil {
			return 0
		}
		var f int64
		if r, _, _ := syscall.SyscallN(qpf.Addr(), uintptr(unsafe.Pointer(&f))); r == 0 {
			return 0
		}
		return f
	})
)

type stopwatch struct {
	ticks int64
	start time.Time
}

func startStopwatch() stopwatch {
	if counterFreq() > 0 {
		return stopwatch{ticks: counter()}
	}
	return stopwatch{start: time.Now()}
}

func (s stopwatch) elapsed() time.Duration {
	f := counterFreq()
	if f <= 0 {
		return time.Since(s.start)
	}
	d := counter() - s.ticks
	return time.Duration(d/f)*time.Second + time.Duration(d%f*int64(time.Second)/f)
}

// clockName says which clock the numbers came from.
func clockName() string {
	if counterFreq() > 0 {
		return "QueryPerformanceCounter"
	}
	return "Go monotonic clock"
}

func counter() int64 {
	var c int64
	syscall.SyscallN(qpc.Addr(), uintptr(unsafe.Pointer(&c)))
	return c
}
