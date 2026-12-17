package storage

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/drive"
)

// Revisioner is an optional Bucket capability: a cheap check for whether
// objects were added or removed. A poller that watches a folder for new
// files uses it to skip the listing while nothing arrives.
//
// A backend implements it only when it can answer much faster than List.
// Use the package function Revision, which returns "" for a backend that
// does not.
type Revisioner interface {
	// Revision returns a token for the set of objects whose key starts
	// with prefix. prev is the token of an earlier call on the same
	// bucket, or "" when there is none; a backend may use it to answer
	// more cheaply.
	//
	// If no object was added or removed since prev was taken, Revision
	// returns prev. An equal, non-empty token therefore proves that a
	// listing would find the same keys. A different token proves nothing:
	// it may change when nothing the caller cares about did, and it may
	// cover more than prefix.
	//
	// An empty token means "cannot tell now", and the caller must list.
	// A backend returns one rather than a token it cannot stand behind,
	// for example while the folder changed so recently that the file
	// system's clock cannot tell that change from the next one.
	//
	// Revision does not see a change to the content of an object that
	// keeps its key. Objects are immutable by replacement, so a caller
	// that cares about content checks it when it reads.
	Revision(ctx context.Context, prefix, prev string) (string, error)
}

// Revision returns b's token for the objects under prefix, or "" when b
// has no cheap check. See Revisioner.
func Revision(ctx context.Context, b Bucket, prefix, prev string) (string, error) {
	r, ok := b.(Revisioner)
	if !ok {
		return "", nil
	}
	return r.Revision(ctx, prefix, prev)
}

// RangeRevisioner is an optional Bucket capability: a cheap check for
// whether objects were added or removed at the low end of the key space.
//
// It is what makes a ranged listing (RangeLister) safe to use. Starting a
// listing after a key is only sound for a caller that knows nothing it
// needs has appeared at or below that key, and a listing is the one thing
// that would have told it. This is the other half: a token that says the
// skipped range is as it was.
//
// A backend implements it only when it can answer much faster than
// listing that range. Use the package function RevisionBelow, which
// returns "" for a backend that does not.
type RangeRevisioner interface {
	// RevisionBelow returns a token for the set of objects whose key
	// sorts at or below `through`, which must not be empty. prev is the
	// token of an earlier call on the same bucket with the same
	// `through`, or "" when there is none.
	//
	// If no object at or below `through` was added or removed since prev
	// was taken, RevisionBelow returns prev. An equal, non-empty token
	// therefore proves that a listing which starts after `through`
	// misses nothing: not an object added beside the ones already there,
	// not one added in a folder that was empty, and not one added in a
	// folder that did not exist at all. A different token proves
	// nothing: it may change when nothing the caller cares about did.
	//
	// An empty token means "cannot tell now", and the caller must list
	// the whole prefix.
	//
	// Like Revisioner, it does not see a change to the content of an
	// object that keeps its key. Objects are immutable by replacement,
	// so a caller that cares about content checks it when it reads.
	RevisionBelow(ctx context.Context, through, prev string) (string, error)
}

// RevisionBelow returns b's token for the objects at or below `through`,
// or "" when b has no cheap check. See RangeRevisioner.
func RevisionBelow(ctx context.Context, bucket Bucket, through, prev string) (string, error) {
	ranged, ok := bucket.(RangeRevisioner)
	if !ok || through == "" {
		return "", nil
	}
	return ranged.RevisionBelow(ctx, through, prev)
}

// revisionGuard is how long a directory's modification time must have been
// settled before Local.Revision stands behind it. A file system stamps
// times from a coarse clock (about 15ms on Windows, a whole second on some
// others), so an entry added just after the stamp we read could carry the
// same stamp, and the token would miss it. Once a stamp is this old, any
// later change has to move it.
var revisionGuard = 2 * time.Second

// Revision implements Revisioner. The token is the modification time of
// every directory under the root. A file system updates a directory's
// modification time when an entry is added to it or removed from it, so
// one stat per directory stands in for listing every file.
//
// The token covers the whole bucket, not only prefix. That is allowed, and
// it is what keeps the check to one stat per directory.
//
// There is no token for a bucket with a directory on a network drive. The
// times come from the server, through a cache that may not show a change
// made by another machine, so they prove nothing about what was added. A
// drive of an unknown kind keeps its token.
func (local *Local) Revision(ctx context.Context, prefix, prev string) (string, error) {
	return local.revision(ctx, "", prev)
}

// RevisionBelow implements RangeRevisioner. It stats the directories that
// can hold a key at or below `through` and no others, so a folder that
// sorts above the boundary -- the one a writer is filling now -- does not
// move the token.
//
// A folder keyed "d/" can hold a key at or below `through` only if "d/"
// itself sorts below it, so that is the test, and it is applied as the
// walk goes down: a folder that fails it is not opened, and neither is
// anything inside it.
//
// The root is always in the token. That is what covers the two things a
// per-folder check cannot see: a file put straight in the root, and a
// whole new folder, which arrives as an entry in the root whatever its
// name.
func (local *Local) RevisionBelow(ctx context.Context, through, prev string) (string, error) {
	if through == "" {
		return "", nil
	}
	return local.revision(ctx, through, prev)
}

// revision answers both capabilities: limit is the top of the range the
// token covers, and "" is the whole bucket.
func (local *Local) revision(ctx context.Context, limit, prev string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if was, dirs, ok := decodeRevision(prev); ok && was == limit && local.stillAt(dirs) {
		return prev, nil
	}
	return local.readRevision(ctx, limit)
}

// revDir is one directory in a token: its path under the root ("" is the
// root itself) and its modification time in nanoseconds.
type revDir struct {
	rel string
	mod int64
}

// stillAt reports whether every directory of a token still has the
// modification time the token recorded. If they all do, no entry was added
// or removed anywhere under the root, so the token still describes the
// bucket, directories included.
func (local *Local) stillAt(dirs []revDir) bool {
	for _, dir := range dirs {
		info, err := os.Stat(filepath.Join(local.root, filepath.FromSlash(dir.rel)))
		if err != nil || !info.IsDir() || info.ModTime().UnixNano() != dir.mod {
			return false
		}
	}
	return len(dirs) > 0
}

// readRevision walks the directories under the root (never the files) and
// builds a token from their modification times. limit, when it is not
// empty, keeps the walk to the directories that can hold a key at or
// below it. It returns "" when a directory changed too recently for its
// stamp to be trusted, or is on a network drive.
func (local *Local) readRevision(ctx context.Context, limit string) (string, error) {
	settled := time.Now().Add(-revisionGuard)
	var dirs []revDir
	// A folder under the root can be the mount point of another file
	// system, so the kind of drive is asked for once per device, not once.
	// Where the system has no device numbers, all count as one.
	trusted := map[uint64]bool{}
	var walk func(dir, rel string) (bool, error)
	walk = func(dir, rel string) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		fi, err := os.Stat(dir)
		if err != nil {
			if isNotExist(err) {
				return true, nil // removed while we walked
			}
			return false, fmt.Errorf("storage: local revision: %w", err)
		}
		if fi.ModTime().After(settled) {
			return false, nil
		}
		device, _ := drive.DeviceOf(fi)
		if !trusted[device] {
			if _, kind, _ := drive.KindAt(dir); kind == drive.Network {
				return false, nil
			}
			trusted[device] = true
		}
		dirs = append(dirs, revDir{rel: rel, mod: fi.ModTime().UnixNano()})
		des, err := os.ReadDir(dir)
		if err != nil {
			if isNotExist(err) {
				return true, nil
			}
			return false, fmt.Errorf("storage: local revision: %w", err)
		}
		for _, de := range des {
			// IsDir is false for a symbolic link, which List does not
			// follow into either.
			if !de.IsDir() || de.Name() == tmpDirName {
				continue
			}
			below := path.Join(rel, de.Name())
			if limit != "" && below+"/" >= limit {
				continue // nothing in it can be at or below the limit
			}
			ok, err := walk(filepath.Join(dir, de.Name()), below)
			if !ok || err != nil {
				return ok, err
			}
		}
		return true, nil
	}
	ok, err := walk(local.root, "")
	if err != nil || !ok || len(dirs) == 0 {
		return "", err
	}
	return encodeRevision(limit, dirs), nil
}

// encodeRevision writes a token: first the range it covers, as a quoted Go
// string ("" is the whole bucket), then one line per directory with the
// modification time in nanoseconds, a space, and the path under the root as
// a quoted Go string.
//
// The range is in the token because an equal token is a licence to skip a
// listing, and a token for one range says nothing about another. Carrying
// it means two tokens are only ever compared when they are about the same
// thing, whatever a caller passes in.
func encodeRevision(limit string, dirs []revDir) string {
	var b strings.Builder
	b.WriteString(strconv.Quote(limit))
	b.WriteByte('\n')
	for _, d := range dirs {
		b.WriteString(strconv.FormatInt(d.mod, 10))
		b.WriteByte(' ')
		b.WriteString(strconv.Quote(d.rel))
		b.WriteByte('\n')
	}
	return b.String()
}

// decodeRevision reads a token written by encodeRevision, returning the
// range it covers and the directories it holds. It reports false for the
// empty token and for anything it does not recognise, which makes the
// caller read the directories again.
func decodeRevision(s string) (string, []revDir, bool) {
	head, body, found := strings.Cut(s, "\n")
	if !found {
		return "", nil, false
	}
	limit, err := strconv.Unquote(head)
	if err != nil {
		return "", nil, false
	}
	var dirs []revDir
	for line := range strings.SplitSeq(strings.TrimSuffix(body, "\n"), "\n") {
		mod, rel, ok := strings.Cut(line, " ")
		if !ok {
			return "", nil, false
		}
		n, err := strconv.ParseInt(mod, 10, 64)
		if err != nil {
			return "", nil, false
		}
		name, err := strconv.Unquote(rel)
		if err != nil || name != path.Clean("/" + name)[1:] {
			return "", nil, false
		}
		dirs = append(dirs, revDir{rel: name, mod: n})
	}
	return limit, dirs, true
}

// Revision implements Revisioner for a prefixed view: it asks the bucket
// underneath, which answers for its whole namespace.
func (s *subBucket) Revision(ctx context.Context, prefix, prev string) (string, error) {
	return Revision(ctx, s.parent, s.prefix+prefix, prev)
}

// RevisionBelow implements RangeRevisioner for a prefixed view. The
// boundary moves into the parent's namespace, where the range it names
// also holds everything below the view itself. That is more than the view
// asked about, which only ever makes the token move when it need not: the
// caller then lists, which is always right.
func (s *subBucket) RevisionBelow(ctx context.Context, through, prev string) (string, error) {
	if through == "" {
		return "", nil
	}
	return RevisionBelow(ctx, s.parent, s.prefix+through, prev)
}
