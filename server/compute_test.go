package server_test

import (
	"net/http/httptest"
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/server"
)

func TestComputeRequiresAuthAndReportsRuntime(t *testing.T) {
	cfg, _ := deployProject(t)
	cfg.MemoryLimit = 32 << 20
	srv, err := server.FromConfig(cfg, server.Token("compute-test"))
	if err != nil {
		t.Fatal(err)
	}
	live := httptest.NewServer(srv.Handler())
	defer live.Close()
	viewer := client{t: t, base: live.URL}
	if status, _ := viewer.do("GET", "/api/compute", nil); status != 401 {
		t.Fatalf("anonymous: %d", status)
	}
	viewer.token = "compute-test"
	var stats map[string]any
	viewer.get("/api/compute", &stats)
	if stats["os"] != runtime.GOOS || stats["arch"] != runtime.GOARCH || stats["logical_cpus"] != float64(runtime.NumCPU()) || stats["engine_limit_bytes"] != float64(cfg.MemoryLimit) || stats["heap_bytes"].(float64) <= 0 || stats["mapped_bytes"].(float64) < stats["heap_bytes"].(float64) {
		t.Fatal(stats)
	}
}
