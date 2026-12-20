package server

import (
	"math"
	"net/http"
	"runtime"
	"runtime/metrics"
	"time"
)

// Compute describes the serving process. Mapped memory includes space
// the runtime reserved and is not a measurement of host RAM or RSS.
func (srv *Server) handleCompute(writer http.ResponseWriter, request *http.Request) {
	readings := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(readings)
	stats := map[string]any{"now": time.Now().UTC(), "os": runtime.GOOS, "arch": runtime.GOARCH,
		"logical_cpus": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0), "goroutines": runtime.NumGoroutine(),
		"heap_bytes": readings[0].Value.Uint64(), "mapped_bytes": readings[1].Value.Uint64(), "gc_cycles": readings[2].Value.Uint64()}
	if limit := readings[3].Value.Uint64(); limit < math.MaxInt64 {
		stats["memory_limit_bytes"] = limit
	}
	if srv.cfg.engineLimit > 0 {
		stats["engine_limit_bytes"] = srv.cfg.engineLimit
	}
	stats["pools"] = srv.poolViews()
	stats["maintenance"] = srv.svc.Maintenance()
	writeJSON(writer, http.StatusOK, stats)
}
