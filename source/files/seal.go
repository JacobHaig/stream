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
// The second is the one that is easy to miss. A file written now has the
// modification time of now, so it sorts above the watermark and must be
// read, whatever its key: a late arrival for an old partition has a low
// key and is new. A file copied in with its old modification time sorts
// below the watermark and is found only by counting what lies there
// (walk.settle). Nothing in the offset rules out either, so no boundary is
// safe on the strength of the watermark alone, and the only thing that
// would have found such a file is the listing this is skipping.
//
// Why the token has to predate the listing. A token taken after a listing
// would cover a file that arrived while the listing was walking past its
// place in the key order: the listing missed it, and the token would then
// say the range was unchanged ever after. So a boundary is only used from
// the listing after the one that confirmed it, and the token is taken
// before that confirming listing. The token travels with its listing
// (sealStart) because a freshness check may list the same source while an
// epoch is being planned, and one must not vouch for the other.
//
// The boundary always lies where the listing leaves one folder for another,
// never between two files of one. The folder a writer is filling has its modification time moved by
// every arrival, so a boundary inside it would make the token differ on
// every check and seal nothing; a boundary below it leaves it out of the
// range the token covers.
//
// A flat landing folder therefore seals nothing, and cannot: its one
// folder changes whenever a file arrives, so no part of it can be called
// unchanged. Its listing stays the size of its history. Partitioned
// folders are what this is for.
//
// The seal lives here and not in the offset. It says nothing a complete
// listing would not say again, so a restart, a new process or a crash
// lists the whole folder once and goes on, and nothing about exactly-once
// rests on it.
type seal struct {
	// after is the boundary. Empty is no seal, and the listing starts at
	// the beginning of the key space.
	after string
	// What the files at or below the boundary come to in readState.Below,
	// so that a listing which starts after it can still check the summary
	// of everything below the watermark.
	summary
}

// sealStart is where one listing may start, and what it may prove about
// the boundary of the next one.
type sealStart struct {
	seal
	// through is the boundary that token covers.
	through string
	// token vouches for the keys at or below through. It was taken before
	// this listing, or before the full listing a seal in force rests on.
	// Empty vouches for nothing.
	token string
	// since is when the source last began to look at every key: now, or
	// for a listing that starts at a seal, when the listing that confirmed
	// the seal began.
	since time.Time
}

// sealCache is what one source knows about its folder's low end.
type sealCache struct {
	mutex sync.Mutex
	// from and reached are the offsets the last complete listing started
	// at and planned. Every file at or below the boundary had been read at
	// from, so the boundary holds for both. The service plans an epoch to
	// see whether there is work, and the engine then plans the same epoch
	// from the same offset; a cache that knew only reached would make the
	// engine list the whole folder.
	from, reached []byte
	// boundary is what that listing worked out, token what vouches for it
	// (empty: nothing yet) and since when the listing behind token began.
	boundary seal
	token    string
	since    time.Time
	// clock is time.Now unless a test says otherwise.
	clock func() time.Time
}

// sealFor is how long a seal may stand before the source lists the whole
// folder again anyway. It is fullListEvery, and for the same reasons: the
// cheap check trusts the file system to move a directory's modification
// time when an entry is added to it, which a network share may be slow to
// do, and a file appended to in place moves no directory at all. A file in
// a sealed folder is a file no listing looks at, so without this bound
// neither would ever be noticed.
const sealFor = fullListEvery

// start says where the listing about to run may start. It is the beginning
// whenever anything is in doubt: another offset, no token, a backend
// without the capability, or an error. Listing more than it had to is the
// only thing that can go wrong here, and it is not wrong.
func (cache *sealCache) start(ctx context.Context, bucket storage.Bucket, from []byte) sealStart {
	now := cache.now()
	cache.mutex.Lock()
	known := bytes.Equal(from, cache.reached) || bytes.Equal(from, cache.from)
	boundary, token, since := cache.boundary, cache.token, cache.since
	cache.mutex.Unlock()
	if !known || boundary.after == "" {
		return sealStart{since: now}
	}
	if token != "" && now.Sub(since) < sealFor {
		current, err := storage.RevisionBelow(ctx, bucket, boundary.after, token)
		if err == nil && current == token {
			return sealStart{seal: boundary, through: boundary.after, token: token, since: since}
		}
	}
	// Either the boundary is new, its time is up, or the range moved under
	// it. Take a token now, before the listing that will say whether the
	// boundary still describes what has been read.
	fresh, err := storage.RevisionBelow(ctx, bucket, boundary.after, "")
	if err != nil || fresh != "" && !trustDirectoryTime(bucket) {
		fresh = ""
	}
	return sealStart{through: boundary.after, token: fresh, since: now}
}

// finish records what a listing from start worked out, for the offset it
// began at and the one it planned. The token start carries vouches for the
// boundary only where the two are the same key.
func (cache *sealCache) finish(from, reached []byte, start sealStart, found seal) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	if found.after == "" {
		cache.from, cache.reached, cache.boundary, cache.token, cache.since = nil, nil, seal{}, "", time.Time{}
		return
	}
	cache.from, cache.reached, cache.boundary = bytes.Clone(from), bytes.Clone(reached), found
	cache.token, cache.since = "", time.Time{}
	if found.after == start.through {
		cache.token, cache.since = start.token, start.since
	}
}

// now is the clock the expiry runs on, which a test moves by hand rather
// than by waiting half a minute.
func (cache *sealCache) now() time.Time {
	if cache.clock != nil {
		return cache.clock()
	}
	return time.Now()
}

// sealRun follows the run of already-read files at the low end of a
// listing, which is what the next listing may start after.
type sealRun struct {
	// broken says a file that ends the run was listed.
	broken bool
	folder string
	// run is the files listed so far, and boundary the run as it stood
	// where the last folder ended, which is the only place a boundary may
	// be.
	run, boundary seal
}

// sealRunFrom continues the run of the seal a listing started after. The
// files it skips were read, so they count towards what this one seals.
func sealRunFrom(started seal) sealRun { return sealRun{run: started, boundary: started} }

// follow takes the next listed file. counted says the file is one the
// summary of what lies below the watermark counts, and so has been read.
func (run *sealRun) follow(info storage.ObjectInfo, counted bool) {
	if run.broken {
		return
	}
	if folder := folderOf(info.Key); folder != run.folder {
		// Every file listed before this one had been read, and the folder
		// that held the last of them has given way to another.
		run.folder, run.boundary = folder, run.run
	}
	if !counted {
		run.broken = true
		return
	}
	run.run.after = info.Key
	run.run.Count++
	run.run.Digest += digestOf(entryOf(info))
}

// folderOf is the part of a key before its last '/': the folder that holds
// the file. It is empty for a file straight in the landing folder.
//
// A boundary may sit at the end of any folder, however deep, so that days
// inside months inside years are sealed a day at a time. Where it sits
// decides only how often the token holds: the token covers every folder
// that can hold a key at or below the boundary, and so the months and years
// above the day, whose times move when a day is added.
func folderOf(key string) string {
	return key[:strings.LastIndexByte(key, '/')+1]
}
