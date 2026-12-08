package stream

import (
	"slices"
	"sync"
	"testing"
)

// mixedPipeline has a SQL table, a Go table and an AppendFlow, so Plan
// records where tables are defined and the inputs of a by-name union.
func mixedPipeline() *Pipeline {
	p := NewPipeline("mix")
	p.SQLFile("gold.sql", "CREATE MATERIALIZED VIEW per_day AS SELECT day, count(*) AS n FROM views GROUP BY day;")
	p.StreamingTable("views", p.ReadTable("s3://lake/views"))
	p.AppendFlow("views", p.SQL("more", "SELECT * FROM STREAM read_files('mem://more/', format => 'json')"))
	return p
}

// The engine plans every pipeline it runs to find the tables they share,
// while the service may plan the same pipeline again to describe it, so
// Plan must be safe to call from several goroutines at once.
func TestPlanConcurrent(t *testing.T) {
	p := mixedPipeline()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				if _, err := p.Plan(); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// Planning again gives the same inputs, so an error that names a union
// input by number names the right one however often Plan ran before.
func TestPlanInputsDoNotGrow(t *testing.T) {
	p := mixedPipeline()
	if _, err := p.Plan(); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	first := slices.Clone(p.inputs["views"])
	p.mu.Unlock()
	for range 3 {
		if _, err := p.Plan(); err != nil {
			t.Fatal(err)
		}
	}
	p.mu.Lock()
	again := p.inputs["views"]
	p.mu.Unlock()
	if len(first) != 2 || !slices.Equal(first, again) {
		t.Fatalf("inputs of views: first plan %q, after more plans %q; want two, unchanged", first, again)
	}
}
