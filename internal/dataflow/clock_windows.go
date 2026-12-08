//go:build windows

package dataflow

import (
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// On Windows, Go's monotonic clock moves only at each timer interrupt
// (about every 0.5 ms, up to 15.6 ms), so time.Since says 0 for most node
// steps. The performance counter counts in steps of about 100 ns.
var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	qpc      = kernel32.NewProc("QueryPerformanceCounter")
	qpf      = kernel32.NewProc("QueryPerformanceFrequency")

	// counterFreq is the number of counter ticks per second, or 0 when the
	// counter cannot be used.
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

// stopwatch measures how long a node step takes.
type stopwatch struct {
	ticks int64     // performance counter at the start, if it is used
	start time.Time // else the time at the start
}

func startStopwatch() stopwatch {
	if counterFreq() > 0 {
		return stopwatch{ticks: counter()}
	}
	return stopwatch{start: time.Now()}
}

// elapsed returns the time since the stopwatch started.
func (s stopwatch) elapsed() time.Duration {
	f := counterFreq()
	if f <= 0 {
		return time.Since(s.start)
	}
	d := counter() - s.ticks
	// d*1e9 can overflow after about 15 minutes at 10 MHz: split it.
	return time.Duration(d/f)*time.Second + time.Duration(d%f*int64(time.Second)/f)
}

// counter reads the performance counter.
func counter() int64 {
	var c int64
	syscall.SyscallN(qpc.Addr(), uintptr(unsafe.Pointer(&c)))
	return c
}
