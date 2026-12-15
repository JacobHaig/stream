package storage

import "context"

// Attributing storage work to a pipeline
//
// A cost budget has to say which pipeline caused a request to an object
// store, and the store's client is far below the engine: it sees a bucket
// and a key, not a pipeline. So the pipeline's name rides on the context
// of every call it makes, and a backend that counts its work reads it from
// there.
//
// The name is not a secret and not a configuration: it changes nothing
// about how a request is made. A backend that does not count simply never
// looks.

type pipelineKey struct{}

// WithPipeline returns a context that says which pipeline the storage work
// done under it belongs to. The engine puts it on every context it gives a
// pipeline, so the tables, sources, checkpoints and event log of that
// pipeline all carry it. An empty name removes the attribution.
func WithPipeline(ctx context.Context, pipeline string) context.Context {
	if pipeline == "" {
		return context.WithValue(ctx, pipelineKey{}, nil)
	}
	return context.WithValue(ctx, pipelineKey{}, pipeline)
}

// PipelineOf returns the pipeline the work under ctx belongs to, or "".
func PipelineOf(ctx context.Context) string {
	name, _ := ctx.Value(pipelineKey{}).(string)
	return name
}
