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

// Include attributes work done ahead to the attempt that used the result.
func (counts *Counts) Include(ahead *Counts) {
	if counts == nil {
		return
	}
	counts.Retries.Add(ahead.Retries.Load())
	counts.Records.Add(ahead.Records.Load())
	counts.Segments.Add(ahead.Segments.Load())
	counts.Files.Add(ahead.Files.Load())
}
