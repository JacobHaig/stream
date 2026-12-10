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
func (l *Local) Revision(ctx context.Context, prefix, prev string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if dirs, ok := decodeRevision(prev); ok && l.stillAt(dirs) {
		return prev, nil
	}
	return l.readRevision(ctx)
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
func (l *Local) stillAt(dirs []revDir) bool {
	for _, d := range dirs {
		fi, err := os.Stat(filepath.Join(l.root, filepath.FromSlash(d.rel)))
		if err != nil || !fi.IsDir() || fi.ModTime().UnixNano() != d.mod {
			return false
		}
	}
	return len(dirs) > 0
}

// readRevision walks the directories under the root (never the files) and
// builds a token from their modification times. It returns "" when a
// directory changed too recently for its stamp to be trusted.
func (l *Local) readRevision(ctx context.Context) (string, error) {
	settled := time.Now().Add(-revisionGuard)
	var dirs []revDir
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
			ok, err := walk(filepath.Join(dir, de.Name()), path.Join(rel, de.Name()))
			if !ok || err != nil {
				return ok, err
			}
		}
		return true, nil
	}
	ok, err := walk(l.root, "")
	if err != nil || !ok || len(dirs) == 0 {
		return "", err
	}
	return encodeRevision(dirs), nil
}

// encodeRevision writes a token: one line per directory, the modification
// time in nanoseconds, a space, and the path under the root as a quoted Go
// string.
func encodeRevision(dirs []revDir) string {
	var b strings.Builder
	for _, d := range dirs {
		b.WriteString(strconv.FormatInt(d.mod, 10))
		b.WriteByte(' ')
		b.WriteString(strconv.Quote(d.rel))
		b.WriteByte('\n')
	}
	return b.String()
}

// decodeRevision reads a token written by encodeRevision. It reports false
// for the empty token and for anything it does not recognise, which makes
// the caller read the directories again.
func decodeRevision(s string) ([]revDir, bool) {
	if s == "" {
		return nil, false
	}
	var dirs []revDir
	for line := range strings.SplitSeq(strings.TrimSuffix(s, "\n"), "\n") {
		mod, rel, ok := strings.Cut(line, " ")
		if !ok {
			return nil, false
		}
		n, err := strconv.ParseInt(mod, 10, 64)
		if err != nil {
			return nil, false
		}
		name, err := strconv.Unquote(rel)
		if err != nil || name != path.Clean("/" + name)[1:] {
			return nil, false
		}
		dirs = append(dirs, revDir{rel: name, mod: n})
	}
	return dirs, true
}

// Revision implements Revisioner for a prefixed view: it asks the bucket
// underneath, which answers for its whole namespace.
func (s *subBucket) Revision(ctx context.Context, prefix, prev string) (string, error) {
	return Revision(ctx, s.parent, s.prefix+prefix, prev)
}
