package files

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/drive"
	"github.com/uhstray-io/stream/storage"
)

// A service checks its sources on every trigger tick, and most checks find
// nothing: the folder has not changed since the last one. Listing a folder
// of ten thousand files to learn that costs a stat per file, which is far
// more than the check is worth and too much to do a few times a second.
//
// idleCache makes that check cheap. After a listing that found no file
// outside the offset, it keeps the bucket's revision token (see
// storage.Revisioner). While the token stays the same the folder holds the
// same keys, so the next check needs no listing at all. For a local folder
// the token is the modification time of each directory: one stat, whatever
// the number of files.
type idleCache struct {
	mu   sync.Mutex
	rev  revision  // the revision when the last listing ran
	from []byte    // the offset that listing found complete
	at   time.Time // when the source last began to look at every file
	// clock is time.Now unless a test says otherwise.
	clock func() time.Time
}

func (cache *idleCache) now() time.Time {
	if cache.clock != nil {
		return cache.clock()
	}
	return time.Now()
}

// fullListEvery is how long the cache may answer before the source lists
// the folder again anyway. The cheap check trusts the file system to
// update a directory's modification time when an entry is added to it.
// Every local file system we know of does; a network share may be slow to
// show it. Listing now and then bounds how late a file can be noticed if
// that trust is misplaced.
//
// It also bounds how late a file changed in place is reported. Appending to
// a file does not touch its directory, so a change made after an idle check
// is found by the next full listing and not before.
const fullListEvery = 30 * time.Second

type revision struct {
	token string
	watch *folderWatch
}

// Storage rejects network revisions but accepts an unknown drive.
// FUSE is unknown because the same driver can serve a local disk or a
// remote share. A writer on another host may leave our directory time
// unchanged. Check each new token before caching it for the source.
func trustDirectoryTime(bucket storage.Bucket) bool {
	local, ok := bucket.(*storage.Local)
	if !ok {
		return true
	}
	name, kind, err := drive.KindAt(local.Root())
	return err == nil && kind != drive.Network && !strings.Contains(strings.ToLower(name), "fuse")
}

// unchanged returns the revision to record with the listing that follows,
// and whether the folder is already known to hold exactly the files in
// from. When it reports true the caller can skip the listing and report
// that there is nothing new.
func (c *idleCache) unchanged(ctx context.Context, b storage.Bucket, from []byte) (rev revision, same bool) {
	c.mu.Lock()
	prev, prevFrom, at := c.rev, c.from, c.at
	c.mu.Unlock()
	if ctx.Err() != nil {
		return revision{}, false
	}
	if c.now().Sub(at) >= fullListEvery {
		prev = revision{}
	} else if prev.watch != nil && prev.watch.unchanged() {
		return prev, bytes.Equal(from, prevFrom)
	}
	token, err := storage.Revision(ctx, b, "", prev.token)
	if err != nil {
		return revision{}, false
	}
	if token == "" {
		return revision{watch: watchFlat(b)}, false
	}
	if token == prev.token {
		return prev, bytes.Equal(from, prevFrom)
	}
	if !trustDirectoryTime(b) {
		return revision{}, false
	}
	return revision{token: token}, false
}

// listed ties the revision taken before the listing to the offset it
// reached. If a limit or settle window left files waiting, there is no
// proof that the offset covers the folder.
//
// looked is when the source last began to look at every file. That is
// before this listing for one that started at a seal, which did not look at
// the files it skipped: taking its own time would let the seal's interval
// and this one add up (see sealStart.since).
func (c *idleCache) listed(rev revision, from []byte, complete bool, looked time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rev == (revision{}) || !complete {
		c.rev, c.from, c.at = revision{}, nil, time.Time{}
		return
	}
	c.rev, c.from, c.at = rev, bytes.Clone(from), looked
}
