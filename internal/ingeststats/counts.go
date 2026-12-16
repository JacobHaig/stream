// Package ingeststats collects file ingestion work for one source attempt.
package ingeststats

import (
	"context"
	"sync/atomic"
)

// Counts belongs to one attempt. File decoders can retry concurrently.
type Counts struct {
	Retries, Records, Segments, Files atomic.Int64
}

type contextKey struct{}

func (counts *Counts) Context(ctx context.Context) context.Context {
	if counts == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, counts)
}

func From(ctx context.Context) *Counts {
	counts, _ := ctx.Value(contextKey{}).(*Counts)
	return counts
}

// IncludeSkips counts only skipped input from a decode whose rows were used.
func (counts *Counts) IncludeSkips(ahead *Counts) {
	if counts == nil || ahead == nil {
		return
	}
	counts.Records.Add(ahead.Records.Load())
	counts.Segments.Add(ahead.Segments.Load())
	counts.Files.Add(ahead.Files.Load())
}
