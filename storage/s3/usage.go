package s3

import (
	"context"
	"sync"

	"github.com/uhstray-io/stream/storage"
)

// Counting what a pipeline costs at the store
//
// S3 charges for requests and for the bytes it sends back, so a cost
// budget needs both per pipeline. The client is the only place that knows
// how many HTTP requests one logical call became: a retried PUT is two
// requests and one commit, and a listing of a large prefix is one call and
// many requests. So the counting happens here, where the requests are, and
// the pipeline it belongs to rides on the context (storage.WithPipeline).
//
// The counters are process-wide and only ever grow, like the runtime's own.
// A reader takes two readings and subtracts, which is what the engine does
// at each end of an epoch. Work with no pipeline on its context (a CLI
// command, a test) is counted under the empty name and never charged to
// anyone.

// Usage is what one pipeline cost at the store since the process started.
type Usage struct {
	// Requests is HTTP requests sent, retries counted separately.
	Requests int64
	// BytesOut is request bodies sent (uploads), BytesIn response bodies
	// received (downloads). BytesIn is the egress a provider bills for.
	BytesOut int64
	BytesIn  int64
}

// Sub returns the usage between an earlier reading and this one.
func (usage Usage) Sub(earlier Usage) Usage {
	return Usage{
		Requests: usage.Requests - earlier.Requests,
		BytesOut: usage.BytesOut - earlier.BytesOut,
		BytesIn:  usage.BytesIn - earlier.BytesIn,
	}
}

var usage struct {
	lock        sync.Mutex
	perPipeline map[string]*Usage
}

// count adds one request to a pipeline's totals.
func count(ctx context.Context, bytesOut, bytesIn int64) {
	pipeline := storage.PipelineOf(ctx)
	usage.lock.Lock()
	defer usage.lock.Unlock()
	if usage.perPipeline == nil {
		usage.perPipeline = map[string]*Usage{}
	}
	total := usage.perPipeline[pipeline]
	if total == nil {
		total = &Usage{}
		usage.perPipeline[pipeline] = total
	}
	total.Requests++
	total.BytesOut += bytesOut
	total.BytesIn += bytesIn
}

// UsageOf returns what a pipeline has cost at the store since the process
// started. An unknown pipeline has cost nothing.
func UsageOf(pipeline string) Usage {
	usage.lock.Lock()
	defer usage.lock.Unlock()
	if total := usage.perPipeline[pipeline]; total != nil {
		return *total
	}
	return Usage{}
}

// AllUsage returns the totals of every pipeline that has used the store,
// perPipeline name. The empty name holds the work no pipeline claimed.
func AllUsage() map[string]Usage {
	usage.lock.Lock()
	defer usage.lock.Unlock()
	out := make(map[string]Usage, len(usage.perPipeline))
	for pipeline, total := range usage.perPipeline {
		out[pipeline] = *total
	}
	return out
}

// ResetUsage forgets every total. It is for tests that want to measure one
// piece of work; production never calls it, because a counter that can go
// backwards cannot be subtracted.
func ResetUsage() {
	usage.lock.Lock()
	defer usage.lock.Unlock()
	usage.perPipeline = map[string]*Usage{}
}
