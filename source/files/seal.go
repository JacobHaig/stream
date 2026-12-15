package files

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// The read watermark took the history out of the offset. The seal takes it
// out of the listing.
//
// A seal is the low end of the key space that the next listing may start
// after: a boundary key, and what the files at or below it come to in the
// offset's summary of what lies below the watermark. A listing that starts
// after the boundary (storage.RangeLister), plus the summary the seal
// carries, is the walk the source would have done with the part it already
// knows left out.
//
// Two things together make a boundary safe to start after, and neither is
// enough alone:
//
//   - a complete listing found that every matching file at or below it had
//     been read, so starting after it cannot leave a file unread; and
//   - the backend says nothing has been added or removed at or below it
//     since before that listing ran (storage.RangeRevisioner).
//
// and neither of those is worth anything for longer than the file system
// can be trusted to move a directory's time when an entry is added to it,
// which is why a seal expires (see sealFor).
//
// The second is the one that is easy to miss. A file written now has the
// modification time of now, so it sorts above the watermark and must be
// read, whatever its key: a late arrival for an old partition has a low
// key and is new. Nothing in the offset rules that out, so no boundary is
// safe on the strength of the watermark alone, and the only thing that
// would have found such a file is the listing this is skipping.
//
// Why the token has to predate the listing. A token taken after a listing
// would cover a file that arrived while the listing was walking past its
// place in the key order: the listing missed it, and the token would then
// say the range was unchanged ever after, so it would never be read. So a
// boundary is only used from the listing after the one that confirmed it,
// and the token is taken before that confirming listing. A boundary
// therefore costs one full listing to establish and nothing afterwards,
// which is the right trade when it moves once a partition rather than once
// an epoch.
//
// The boundary is always the end of a whole folder, never a key inside
// one. The folder a writer is filling has its modification time moved by
// every arrival, so a boundary inside it would make the token differ on
// every check and seal nothing; a boundary below it leaves it out of the
// range the token covers.
//
// A flat landing folder therefore seals nothing, and cannot: its one
// folder changes whenever a file arrives, so no part of it can be called
// unchanged. Its listing stays the size of its history. Partitioned
// folders are what this is for, and there the cost of a check falls to one
// stat per partition however many files the partitions hold.
//
// The seal lives here and not in the offset. It says nothing a complete
// listing would not say again, so a restart, a new process or a crash
// lists the whole folder once and goes on. Offsets written by any release
// load unchanged, and nothing about exactly-once rests on it: the worst a
// stale seal can do is make the source list more than it had to.
type seal struct {
	// after is the boundary. Empty is no seal, and the listing starts at
	// the beginning of the key space.
	after string
	// count and digest are what the files at or below the boundary come
	// to in readState.Below, so that a listing which starts after it can
	// still check the summary of everything below the watermark.
	count  int64
	digest uint64
}

// sealCache is what one source knows about its folder's low end. It holds
// the offset it is about, because a seal says which files had been read,
// which is only true of the offset that recorded them.
type sealCache struct {
	mutex sync.Mutex
	// offset is the offset the rest of this describes.
	offset []byte
	// boundary is what the last complete listing worked out.
	boundary seal
	// confirmed is a token for boundary.after taken before a complete listing
	// that agreed with it. Empty means the boundary is not usable yet.
	confirmed string
	// taking is a token for boundary.after taken before the listing running
	// now. A listing that agrees with the boundary promotes it.
	taking string
	// since is when confirmed was taken. A seal is only as good as the
	// file system's word that a directory's time moves when an entry is
	// added to it, so it is dropped now and then whatever that word is.
	since time.Time
	// clock is time.Now unless a test says otherwise.
	clock func() time.Time
}

// sealFor is how long a seal may stand before the source lists the whole
// folder again anyway. It is fullListEvery, and for the same reason: the
// cheap check trusts the file system to move a directory's modification
// time when an entry is added to it, and a network share may be slow to
// show it. The idle cache already bounds how late a file can be noticed
// if that trust is misplaced; a seal must not be the thing that makes the
// bound unlimited, because a file that lands in a sealed folder is a file
// no listing would look at again.
//
// What this costs is one full listing every half minute, however often
// the source is checked. What it buys is that the longest a file can go
// unread is the same half minute it was before, with or without a seal.
const sealFor = fullListEvery

// start returns the seal the listing about to run may start after, and
// prepares the boundary that a later listing will be able to use. It
// returns no seal, and so a listing from the beginning, whenever anything
// is in doubt: a different offset, no token, a backend without the
// capability, or an error. Listing more than it had to is the only thing
// that can go wrong here, and it is not wrong.
func (cache *sealCache) start(ctx context.Context, bucket storage.Bucket, from []byte) seal {
	cache.mutex.Lock()
	if !bytes.Equal(from, cache.offset) {
		cache.offset, cache.boundary, cache.confirmed, cache.taking = nil, seal{}, "", ""
		cache.since = time.Time{}
	}
	usable, confirmed, since := cache.boundary, cache.confirmed, cache.since
	cache.mutex.Unlock()
	if usable.after == "" {
		return seal{}
	}
	if confirmed != "" && cache.now().Sub(since) >= sealFor {
		confirmed = "" // list it all again now and then, whatever the token says
	}
	if confirmed != "" {
		now, err := storage.RevisionBelow(ctx, bucket, usable.after, confirmed)
		if err == nil && now == confirmed {
			return usable
		}
	}
	// Either the boundary is new or the range moved under it. Take a
	// token now, before the listing that will say whether the boundary
	// still describes what has been read, and list the whole folder.
	fresh, err := storage.RevisionBelow(ctx, bucket, usable.after, "")
	if err != nil {
		fresh = ""
	}
	cache.mutex.Lock()
	cache.confirmed, cache.taking = "", fresh
	cache.mutex.Unlock()
	return seal{}
}

// finish records what the listing worked out, against the offset it ends
// at. A boundary that the listing agreed with takes the token that was
// taken before it; a boundary that moved starts again without one.
func (cache *sealCache) finish(reached []byte, found seal) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	if found.after == "" {
		cache.offset, cache.boundary, cache.confirmed, cache.taking = nil, seal{}, "", ""
		cache.since = time.Time{}
		return
	}
	switch {
	case found.after != cache.boundary.after:
		cache.confirmed, cache.since = "", time.Time{} // nothing vouches for it yet
	case cache.confirmed == "":
		cache.confirmed, cache.since = cache.taking, cache.now()
	}
	cache.taking = ""
	cache.offset, cache.boundary = bytes.Clone(reached), found
}

// now is the clock the expiry runs on, which a test moves by hand rather
// than by waiting half a minute.
func (cache *sealCache) now() time.Time {
	if cache.clock != nil {
		return cache.clock()
	}
	return time.Now()
}

// topFolder is the first segment of a key: the folder whose end a boundary
// may sit at. A key with no '/' is its own folder, so a file straight in
// the landing folder ends a run instead of extending one. That is right
// rather than merely safe: such a file is in no folder that a check could
// call unchanged on its own.
func topFolder(key string) string {
	if cut := strings.IndexByte(key, '/'); cut >= 0 {
		return key[:cut]
	}
	return key
}
