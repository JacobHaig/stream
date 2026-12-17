package nodemem

import "context"

// shareKey is the context key of a share.
type shareKey struct{}

// WithShare returns a context under which one source may hold at most that
// many bytes of source data at once: its share of a limit the engine keeps
// for all of its pipelines. A source applies it with Within.
//
// It travels in the context because a source may belong to two pipelines,
// or to two engines, that give it different shares.
func WithShare(ctx context.Context, bytes int64) context.Context {
	return context.WithValue(ctx, shareKey{}, Bound{Bytes: bytes, From: OriginShare})
}

// Shared reports whether ctx carries a share. A source that has one holds
// rows only for the read it is in: what it keeps for later is memory that
// nobody has set aside.
func Shared(ctx context.Context) bool {
	_, shared := ctx.Value(shareKey{}).(Bound)
	return shared
}

// Within returns the smaller of the bound and the share ctx carries, or the
// bound itself when ctx carries none.
func (bound Bound) Within(ctx context.Context) Bound {
	if share, shared := ctx.Value(shareKey{}).(Bound); shared && share.Bytes < bound.Bytes {
		return share
	}
	return bound
}
