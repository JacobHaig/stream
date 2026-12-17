package files

import "context"

// A pipeline over a cost budget that throttles reads less in one epoch. The
// engine then asks a source for LatestWithin instead of Latest, with the
// number of parts the epoch may take. A part of a file source is one whole
// file: the epoch takes at most that many, and at least one, so a throttled
// pipeline always moves on.
//
// Nothing is remembered between calls. The offset names the files an epoch
// took, so the next call without a throttle takes a full batch from the
// same offset, and the files come in the same order either way.

// throttled returns the configuration with the per-epoch limits of a throttled
// epoch. A limit the pipeline set itself stays when it is the smaller one.
func (cfg config) throttled(parts int) config {
	parts = max(parts, 1)
	if cfg.maxFiles <= 0 || cfg.maxFiles > parts {
		cfg.maxFiles = parts
	}
	return cfg
}

// LatestWithin is Latest for an epoch that takes at most parts files.
func (src *source[T]) LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	return src.latest(ctx, from, src.cfg.throttled(parts))
}

// LatestWithin is Latest for an epoch that takes at most parts files.
//
// The first epoch of a source whose schema may grow only during the initial
// load (GrowSchemaOnce) is not made smaller. That epoch is the initial load,
// so leaving files out of it would fix the schema before they were seen, and
// the throttle would decide what the pipeline can read.
func (src *RowsSource) LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	if len(from) == 0 && src.cfg.policy == GrowSchemaOnce {
		return src.Latest(ctx, from)
	}
	return src.latest(ctx, from, src.cfg.throttled(parts))
}
