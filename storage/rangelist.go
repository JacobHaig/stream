package storage

import (
	"context"
	"iter"
	"slices"
	"strings"
)

// RangeLister is an optional Bucket capability: a listing that starts after
// a key, so a caller that has already dealt with the low end of the key
// space does not pay for it again.
//
// A backend implements it only when it can answer faster than List plus a
// filter: a local directory prunes whole subtrees and stats no file it
// skips, and S3 sends start-after so the skipped keys never cross the
// network. Use the package function ListFrom, which filters a full listing
// for a backend that does not.
type RangeLister interface {
	// ListFrom yields every object whose key starts with prefix and sorts
	// strictly after `after`, in byte order by key: the objects
	// List(ctx, prefix) yields, less those at or below `after`. An empty
	// `after` is List.
	//
	// `after` is a boundary, not a key: it need not name an object and it
	// need not be a valid key, so that a caller can name the end of a
	// range it has finished with. A boundary that cuts a whole folder off
	// has to sort above every key the folder can hold, which no key inside
	// it does: "orders/2024-06-30/" is that folder's start and cuts
	// nothing, while "orders/2024-06-300" is above all of it, because '0'
	// sorts above '/'.
	//
	// If an error occurs it is yielded once, as the last element.
	ListFrom(ctx context.Context, prefix, after string) iter.Seq2[ObjectInfo, error]
}

// ListFrom lists the objects under prefix whose key sorts after `after`, in
// key order. It uses the bucket's own ranged listing where it has one (see
// RangeLister) and filters a full listing where it has not, so the answer is
// the same for every backend and only some are fast.
//
// A caller that skips part of the key space must know by other means that
// nothing it needs is hiding there: a listing is the only thing that says
// what a bucket holds, and this one has been told not to look.
func ListFrom(ctx context.Context, bucket Bucket, prefix, after string) iter.Seq2[ObjectInfo, error] {
	if ranged, ok := bucket.(RangeLister); ok {
		return ranged.ListFrom(ctx, prefix, after)
	}
	if after == "" {
		return bucket.List(ctx, prefix)
	}
	return func(yield func(ObjectInfo, error) bool) {
		for info, err := range bucket.List(ctx, prefix) {
			if err != nil {
				yield(ObjectInfo{}, err)
				return
			}
			if info.Key <= after {
				continue
			}
			if !yield(info, nil) {
				return
			}
		}
	}
}

// ListFrom implements RangeLister. The walk prunes: a directory whose whole
// subtree sorts at or below `after` is not opened, and a file at or below it
// is not stat'ed, so a skipped file costs nothing at all.
func (local *Local) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[ObjectInfo, error] {
	return local.listing(ctx, prefix, after)
}

// prunedDir reports whether every key under the directory keyed dirKey (a
// key ending in '/') sorts at or below `after`, so the walk can skip it.
//
// Every such key is dirKey+rest. If `after` starts with dirKey the boundary
// falls inside the directory, so it must be opened. Otherwise, if `after`
// sorts above dirKey, the two differ at some byte inside dirKey where
// `after` is the larger, and every key that starts with dirKey differs from
// `after` at that same byte and is therefore smaller.
func prunedDir(dirKey, after string) bool {
	if after == "" {
		return false
	}
	return !strings.HasPrefix(after, dirKey) && after >= dirKey
}

// ListFrom implements RangeLister.
func (mem *Mem) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[ObjectInfo, error] {
	return func(yield func(ObjectInfo, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(ObjectInfo{}, err)
			return
		}
		mem.mu.RLock()
		infos := make([]ObjectInfo, 0, len(mem.objects))
		for key, object := range mem.objects {
			if strings.HasPrefix(key, prefix) && key > after {
				infos = append(infos, object.info(key))
			}
		}
		mem.mu.RUnlock()
		slices.SortFunc(infos, func(left, right ObjectInfo) int { return strings.Compare(left.Key, right.Key) })
		for _, info := range infos {
			if !yield(info, nil) {
				return
			}
		}
	}
}

// ListFrom implements RangeLister for a prefixed view. The boundary moves
// into the parent's namespace with the prefix in front of it, so that it
// still cuts the same objects; an empty boundary stays empty, because the
// prefix itself sorts below every key under it and cutting there would be
// no cut at all.
func (view *subBucket) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[ObjectInfo, error] {
	return func(yield func(ObjectInfo, error) bool) {
		parentAfter := ""
		if after != "" {
			parentAfter = view.prefix + after
		}
		for info, err := range ListFrom(ctx, view.parent, view.prefix+prefix, parentAfter) {
			if err != nil {
				yield(ObjectInfo{}, err)
				return
			}
			info.Key = strings.TrimPrefix(info.Key, view.prefix)
			if !yield(info, nil) {
				return
			}
		}
	}
}
