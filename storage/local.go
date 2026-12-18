package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// tmpDirName is the directory, directly under a Local root, that holds files
// being written. A key segment with this name is reserved, and List skips
// directories with this name at any depth.
const tmpDirName = ".storage-tmp"

// maxDirRaces bounds the retries when a concurrent Delete removes a parent
// directory while Put is creating it or moving a file into it.
const maxDirRaces = 64

// dirRetryPause waits before retry attempt+1 of a read that Windows
// refused for a moment. A variable so that a test can act at the moment of
// the retry.
var dirRetryPause = racePause

// Local is a Bucket stored in a directory of the local file system. Key
// "a/b/c" is the file <root>/a/b/c.
//
// Put writes a temporary file, syncs it, and renames it into place, so
// readers never see partial content. PutIfAbsent hard-links the synced
// temporary file to the key, which fails if the key exists, so exactly one of
// several concurrent writers wins. On a file system without hard links it
// falls back to an exclusive create (O_EXCL), which is still race-free
// between writers, but a concurrent reader can then see a partly written
// object. New directories are synced into their parents, so a successful
// write survives a crash.
//
// Differences from S3:
//
//   - Name folding. On a case-insensitive file system (the default on macOS
//     and Windows), keys that differ only in letter case name the same file,
//     and on a Unicode-normalizing one (macOS APFS) so do the NFC and NFD
//     forms of a key. Put of "DIR/X" then replaces "dir/x", and Open("DIR/X")
//     reads it. List is exact: it builds keys from the names stored on disk,
//     so it only returns keys as they were written, and List("DIR/") does
//     not match "dir/x". CaseInsensitive and NormalizesUnicode report what
//     NewLocal detected. Pipelines that need case-distinct keys must use a
//     case-sensitive file system, mem or S3.
//   - Length. File systems limit a segment to 255 bytes and a whole path to
//     PATH_MAX (1024 bytes on macOS, including the root). Keys that the file
//     system rejects as too long fail with ErrInvalidKey.
//   - A key cannot be both an object and a prefix followed by '/' of another
//     object ("a" and "a/b"), because "a" cannot be both a file and a
//     directory.
//   - The segment ".storage-tmp" is reserved.
//   - On Windows a segment must also be a name Windows allows (see
//     ValidateLocalKey): "a?b", "CON" or "end." are ErrInvalidKey there.
//     Readers share delete access and Put renames with POSIX semantics,
//     so, as on other systems, an object can be replaced or deleted while
//     it is being read.
//   - List skips files whose names are not valid keys, and does not descend
//     into symbolic links to directories (symbolic links to files are
//     listed).
//   - Delete removes directories that become empty.
type Local struct {
	// Writers may place siblings concurrently. Keep directory pruning
	// out of the interval from creating the parent through syncing it.
	// Other processes and bucket handles still need the retries in place.
	parents           sync.RWMutex
	root              string
	caseInsensitive   bool
	normalizesUnicode bool
	dev               *device // for sync groups; nil: writes are always durable
}

func openLocal(ctx context.Context, dir string) (Bucket, error) {
	if ctx.Value(readOnlyKey{}) != true {
		return NewLocal(dir)
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("storage: local bucket %q: %w", dir, err)
	}
	info, err := os.Stat(root)
	if errors.Is(err, fs.ErrNotExist) {
		// Snapshot the empty bucket. If an existing root disappears later,
		// Local.List must still report that error.
		return missingLocal{Mem: NewMem(), root: root}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("storage: local bucket %q: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("storage: local bucket %q: not a directory", dir)
	}
	return &Local{root: root}, nil
}

// NewLocal returns a Bucket rooted at dir, creating the directory if it does
// not exist. It probes the file system for name folding (see Local) with a
// temporary file under the root; if the root is read-only the probe cannot
// run and both CaseInsensitive and NormalizesUnicode report false.
func NewLocal(dir string) (*Local, error) {
	if dir == "" {
		return nil, errors.New("storage: local bucket needs a directory")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("storage: local bucket %q: %w", dir, err)
	}
	l := &Local{root: abs}
	if err := l.ensureRoot(modeDurable); err != nil {
		return nil, fmt.Errorf("storage: local bucket %q: %w", dir, err)
	}
	l.caseInsensitive, l.normalizesUnicode = probeFolding(filepath.Join(abs, tmpDirName))
	l.dev = localDevice(abs)
	return l, nil
}

// Root returns the absolute directory that holds the bucket's objects.
func (l *Local) Root() string { return l.root }

// CaseInsensitive reports whether the file system under the root treats
// names that differ only in letter case as the same name.
func (l *Local) CaseInsensitive() bool { return l.caseInsensitive }

// NormalizesUnicode reports whether the file system under the root treats
// the NFC and NFD forms of a name as the same name.
func (l *Local) NormalizesUnicode() bool { return l.normalizesUnicode }

// probeFolding creates a file in dir and checks whether its upper-case and
// NFD spellings resolve to it.
func probeFolding(dir string) (caseInsensitive, normalizes bool) {
	if os.MkdirAll(dir, 0o755) != nil {
		return false, false
	}
	const nfc, nfd = "\xc3\xa9", "e\xcc\x81" // "é" composed and decomposed
	f, err := os.CreateTemp(dir, "fold-probe-*-a"+nfc)
	if err != nil {
		return false, false
	}
	name := f.Name()
	f.Close()
	defer os.Remove(name)
	stem := strings.TrimSuffix(name, "a"+nfc)
	same := func(alias string) bool {
		a, err1 := os.Stat(name)
		b, err2 := os.Stat(alias)
		return err1 == nil && err2 == nil && os.SameFile(a, b)
	}
	return same(stem + "A" + nfc), same(stem + "a" + nfd)
}

// ValidateLocalKey reports whether the local backend can store key on
// this system. It is ValidateKey, plus two rules of the local backend: the
// segment ".storage-tmp" is reserved, and on Windows a segment must be a
// name Windows allows (no < > : " | ? * or control characters, no
// trailing dot or space, not a device name such as CON or NUL, at most
// 255 UTF-16 code units). Every operation on a key it rejects fails with
// ErrInvalidKey.
func ValidateLocalKey(key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == tmpDirName {
			return fmt.Errorf("%w %q: segment %q is reserved by the local backend", ErrInvalidKey, key, tmpDirName)
		}
		if reason := localNameProblem(seg); reason != "" {
			return fmt.Errorf("%w %q: %s", ErrInvalidKey, key, reason)
		}
	}
	return nil
}

func (l *Local) path(key string) (string, error) {
	if err := ValidateLocalKey(key); err != nil {
		return "", err
	}
	return filepath.Join(l.root, filepath.FromSlash(key)), nil
}

func isNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

func localETag(fi fs.FileInfo) string {
	return strconv.FormatInt(fi.ModTime().UnixNano(), 16) + "-" + strconv.FormatInt(fi.Size(), 16)
}

// wrapErr turns a file system error for key into the package's errors:
// missing files become ErrNotExist, names that are too long ErrInvalidKey.
func (l *Local) wrapErr(op, key string, err error) error {
	switch {
	case errors.Is(err, syscall.ENAMETOOLONG):
		return fmt.Errorf("%w %q: too long for the local file system "+
			"(limits: 255 bytes per segment, PATH_MAX for the whole path including the root %q): %v",
			ErrInvalidKey, key, l.root, err)
	case isNotExist(err):
		return fmt.Errorf("storage: local %q: %w", key, ErrNotExist)
	}
	return fmt.Errorf("storage: local %s %q: %w", op, key, err)
}

// Open implements Bucket.
func (l *Local) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	file, err := l.openFile(ctx, key)
	if err != nil {
		return nil, err
	}
	return file, nil
}

// OpenRange implements RangeOpener. It seeks the open file to offset, so
// the bytes before the range are never read. Seeking at or past the end of
// the file is allowed and gives a reader that reports io.EOF at once.
func (local *Local) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ValidateRange(offset, length); err != nil {
		return nil, err
	}
	file, err := local.openFile(ctx, key)
	if err != nil {
		return nil, err
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		file.Close()
		return nil, local.wrapErr("seek", key, err)
	}
	return &boundedReader{limited: io.LimitReader(file, length), object: file}, nil
}

// openFile opens the file that holds key for reading, and fails with
// ErrNotExist unless it is a regular file.
func (local *Local) openFile(ctx context.Context, key string) (*os.File, error) {
	p, err := local.path(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := openRead(p)
	if err != nil {
		return nil, local.wrapErr("open", key, err)
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, local.wrapErr("open", key, err)
	}
	if !fi.Mode().IsRegular() {
		f.Close()
		return nil, local.wrapErr("open", key, fs.ErrNotExist)
	}
	return f, nil
}

// Stat implements Bucket.
func (l *Local) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	p, err := l.path(key)
	if err != nil {
		return ObjectInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	fi, err := os.Stat(p)
	if err != nil {
		return ObjectInfo{}, l.wrapErr("stat", key, err)
	}
	if !fi.Mode().IsRegular() {
		return ObjectInfo{}, l.wrapErr("stat", key, fs.ErrNotExist)
	}
	return ObjectInfo{Key: key, Size: fi.Size(), ModTime: fi.ModTime(), ETag: localETag(fi)}, nil
}

// writeTemp copies r into a new, synced file in the bucket's temporary
// directory and returns its path.
func (l *Local) writeTemp(ctx context.Context, r io.Reader, mode writeMode) (string, error) {
	dir := filepath.Join(l.root, tmpDirName)
	if err := l.ensureRoot(mode); err != nil {
		return "", err
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	f, err := os.CreateTemp(dir, "put-*")
	if err != nil {
		return "", err
	}
	_, err = copyCtx(ctx, f, r)
	if err == nil {
		err = syncFile(f, mode)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// ensureRoot creates the root directory if needed, syncing it into its
// parent. The root is never pruned, so this does not race with Delete.
func (l *Local) ensureRoot(mode writeMode) error {
	mode = dirMode(mode)
	if fi, err := os.Stat(l.root); err == nil {
		if !fi.IsDir() {
			return fmt.Errorf("%s is not a directory", l.root)
		}
		return nil
	}
	if err := os.MkdirAll(l.root, 0o755); err != nil {
		return err
	}
	return syncDir(filepath.Dir(l.root), mode)
}

// ensureDir creates dir, which is under the root, one level at a time, and
// syncs each directory it creates into its parent. A level that already
// exists is accepted; if a concurrent Delete prunes it before the next
// level is made, the next Mkdir fails with ENOENT and the caller retries.
func (l *Local) ensureDir(dir string, mode writeMode) error {
	mode = dirMode(mode)
	if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
		return nil
	}
	if err := l.ensureRoot(mode); err != nil {
		return err
	}
	rel, err := filepath.Rel(l.root, dir)
	if err != nil || rel == "." {
		return err
	}
	p := l.root
	for part := range strings.SplitSeq(rel, string(filepath.Separator)) {
		parent := p
		p = filepath.Join(p, part)
		err := os.Mkdir(p, 0o755)
		switch {
		case err == nil:
			if err := syncDir(parent, mode); err != nil {
				return err
			}
		case errors.Is(err, fs.ErrExist):
			// Made by someone else, or a file (then the next step fails
			// with ENOTDIR, which is not retried).
		default:
			return err
		}
	}
	return nil
}

// errLinkUnsupported marks a link failure that means the file system
// cannot hard-link, so PutIfAbsent may fall back to an exclusive create.
var errLinkUnsupported = errors.New("hard links unsupported")

// errPrefixConflict reports a key that is the directory of other keys.
var errPrefixConflict = errors.New("key is a prefix of other keys, so the local backend cannot store it")

// place moves the finished temporary file tmp to dst: by rename (Put), or
// by hard link (PutIfAbsent), which returns ErrExists only if dst is an
// existing non-directory. It retries the races with a concurrent Delete
// pruning dst's parent directories.
func (l *Local) place(tmp, dst string, link bool, mode writeMode) error {
	dir := filepath.Dir(dst)
	for attempt := 0; ; attempt++ {
		retry := attempt < maxDirRaces
		if err := l.ensureDir(dir, mode); err != nil {
			// ENOENT: an ancestor was pruned between two Mkdir calls.
			// EINVAL: macOS reports Mkdir in a directory being removed so.
			if retry && (errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EINVAL) || transientErr(err)) {
				racePause(attempt)
				continue
			}
			return err
		}
		var err error
		if link {
			err = os.Link(tmp, dst)
		} else {
			err = rename(tmp, dst)
		}
		if err == nil {
			return syncDir(dir, mode)
		}
		if errors.Is(err, syscall.ENAMETOOLONG) {
			return err
		}
		if errors.Is(err, syscall.ENOTDIR) {
			// A parent of the key is a file: not retried. On Windows
			// ENOTDIR is also "path not found", which a concurrent Delete
			// that pruned dir causes; that is retried.
			if !retry || l.fileInPath(dir) {
				return err
			}
			racePause(attempt)
			continue
		}
		if retry && (errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EINVAL)) {
			racePause(attempt)
			continue // the parent was pruned after ensureDir (EINVAL on macOS)
		}
		fi, serr := os.Lstat(dst)
		if retry && transientErr(err) && !(serr == nil && fi.IsDir()) {
			// Windows: the parent is being removed, or another writer
			// holds dst for a moment.
			racePause(attempt)
			continue
		}
		if serr == nil && fi.IsDir() {
			// An empty directory left by a pruning race can be replaced.
			if retry && os.Remove(dst) == nil {
				continue
			}
			return errPrefixConflict
		}
		if link && errors.Is(err, fs.ErrExist) {
			if serr == nil {
				return ErrExists
			}
			if retry {
				continue // deleted again in the meantime
			}
		}
		if link && linkUnsupported(err) {
			return fmt.Errorf("%w: %w", errLinkUnsupported, err)
		}
		return err
	}
}

// fileInPath reports whether the nearest existing ancestor of dir (or dir
// itself) under the root is not a directory.
func (l *Local) fileInPath(dir string) bool {
	for d := dir; strings.HasPrefix(d, l.root); d = filepath.Dir(d) {
		if fi, err := os.Lstat(d); err == nil {
			return !fi.IsDir()
		}
		if d == l.root {
			break
		}
	}
	return false
}

func linkUnsupported(err error) bool {
	if linkUnsupportedOS(err) {
		return true
	}
	for _, e := range []syscall.Errno{syscall.EPERM, syscall.ENOTSUP, syscall.EOPNOTSUPP, syscall.EXDEV, syscall.EMLINK} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// dirMode is the mode in which a write in mode creates folders: a
// best-effort write creates them durably, as later writes into a folder
// do not sync its entry in its parent again.
func dirMode(mode writeMode) writeMode {
	if mode == modeBestEffort {
		return modeDurable
	}
	return mode
}

// syncDir makes a rename, link or new entry in dir durable (for a write in
// a sync group: as durable as the group's mode makes it).
func syncDir(dir string, mode writeMode) error {
	if mode == modeBestEffort {
		return nil
	}
	d, err := openDir(dir)
	if err != nil || d == nil {
		return err // d == nil: this file system cannot sync a directory
	}
	err = syncFile(d, mode)
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// syncMode returns the sync group and write mode of a write made with ctx.
// A bucket whose device is unknown writes durably.
func (l *Local) syncMode(ctx context.Context) (*SyncGroup, writeMode) {
	g, mode := syncFrom(ctx)
	if mode == modeBestEffort {
		return g, mode
	}
	if g == nil || (deviceSyncs && l.dev == nil) {
		return nil, modeDurable
	}
	return g, mode
}

// beforePlace orders the finished temporary file of an ordered write, and
// every write of its group that finished earlier, before the name that
// place is about to give it: a barrier on the bucket's device, after a
// full flush of the other devices the group wrote to (a barrier orders one
// device only). Concurrent callers share the barrier.
func (l *Local) beforePlace(g *SyncGroup, mode writeMode) error {
	if mode != modeOrdered || !deviceSyncs {
		return nil
	}
	if err := g.flushOthers(l.dev); err != nil {
		return err
	}
	return l.dev.sync(false, l.root)
}

// placed records a finished write of a sync group.
func (l *Local) placed(g *SyncGroup) {
	stats.writes.Add(1)
	if g != nil {
		g.wrote(l.dev, l.root)
	}
}

// Put implements Bucket.
func (l *Local) Put(ctx context.Context, key string, r io.Reader) error {
	p, err := l.path(key)
	if err != nil {
		return err
	}
	g, mode := l.syncMode(ctx)
	tmp, err := l.writeTemp(ctx, r, mode)
	if err == nil {
		err = l.beforePlace(g, mode)
	}
	if err != nil {
		os.Remove(tmp)
		return fmt.Errorf("storage: local put %q: %w", key, err)
	}
	l.parents.RLock()
	defer l.parents.RUnlock()
	if err := l.place(tmp, p, false, mode); err != nil {
		os.Remove(tmp)
		return l.wrapPlaceErr(key, err)
	}
	l.placed(g)
	return nil
}

func (l *Local) wrapPlaceErr(key string, err error) error {
	switch {
	case errors.Is(err, ErrExists):
		return fmt.Errorf("storage: local %q: %w", key, ErrExists)
	case errors.Is(err, syscall.ENAMETOOLONG):
		return l.wrapErr("put", key, err)
	}
	return fmt.Errorf("storage: local put %q: %w", key, err)
}

// PutIfAbsent implements Bucket.
func (l *Local) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	p, err := l.path(key)
	if err != nil {
		return err
	}
	g, mode := l.syncMode(ctx)
	tmp, err := l.writeTemp(ctx, r, mode)
	if err != nil {
		return fmt.Errorf("storage: local put %q: %w", key, err)
	}
	defer os.Remove(tmp)
	if err := l.beforePlace(g, mode); err != nil {
		return fmt.Errorf("storage: local put %q: %w", key, err)
	}

	l.parents.RLock()
	defer l.parents.RUnlock()
	err = l.place(tmp, p, true, mode)
	if errors.Is(err, errLinkUnsupported) {
		err = l.copyExclusive(tmp, p, mode)
	}
	if err != nil {
		return l.wrapPlaceErr(key, err)
	}
	l.placed(g)
	return nil
}

// copyExclusive is the PutIfAbsent fallback for file systems without hard
// links. Its directory is already made by the failed link attempt.
func (l *Local) copyExclusive(src, dst string, mode writeMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			if fi, serr := os.Lstat(dst); serr == nil && !fi.IsDir() {
				return ErrExists
			}
			return errPrefixConflict
		}
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = syncFile(out, mode)
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(dst)
		return err
	}
	return syncDir(filepath.Dir(dst), mode)
}

// Delete implements Bucket. It also removes parent directories that become
// empty, up to the bucket root.
func (l *Local) Delete(ctx context.Context, key string) error {
	p, err := l.path(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fi, err := os.Lstat(p)
	if err != nil {
		if isNotExist(err) {
			return nil
		}
		return l.wrapErr("delete", key, err)
	}
	if fi.IsDir() {
		return nil // a prefix, not an object
	}
	if err := os.Remove(p); err != nil && !isNotExist(err) {
		return l.wrapErr("delete", key, err)
	}
	l.parents.Lock()
	defer l.parents.Unlock()
	for dir := filepath.Dir(p); dir != l.root && strings.HasPrefix(dir, l.root); dir = filepath.Dir(dir) {
		if os.Remove(dir) != nil {
			break // not empty, or already gone
		}
	}
	return nil
}

// List implements Bucket. It walks the tree from the root in key order, so
// it streams without loading the whole listing into memory. Keys are built
// from the names read from disk and matched against prefix byte for byte,
// so a file system that folds case or Unicode form cannot make List return
// a spelling that was never written.
func (local *Local) List(ctx context.Context, prefix string) iter.Seq2[ObjectInfo, error] {
	return local.listing(ctx, prefix, "")
}

// listing is List and ListFrom: the walk below the root, cut off at `after`
// (see RangeLister). An empty `after` cuts nothing.
func (local *Local) listing(ctx context.Context, prefix, after string) iter.Seq2[ObjectInfo, error] {
	return func(yield func(ObjectInfo, error) bool) {
		// Opening the bucket creates the root and nothing prunes it, so a
		// root that is missing now was removed from under us. The walk
		// below treats a directory it cannot read as empty, which is
		// right for a subdirectory removed concurrently and wrong for the
		// root: "the bucket is empty" is not a truth a caller can act on.
		info, err := os.Stat(local.root)
		if err == nil && !info.IsDir() {
			err = fmt.Errorf("%s is not a directory", local.root)
		}
		if err != nil {
			yield(ObjectInfo{}, fmt.Errorf("storage: local list: %w", err))
			return
		}
		local.walk(ctx, local.root, "", prefix, after, yield)
	}
}

type walkEntry struct {
	name    string
	sortKey string // name, plus '/' for directories, so the walk is in key order
	isDir   bool
	path    string
}

// walk yields the objects below dir, whose key prefix is keyPrefix, that
// start with keyPrefix+rest and sort after `after` (empty: all of them). It
// returns false when iteration must stop.
func (l *Local) walk(ctx context.Context, dir, keyPrefix, rest, after string, yield func(ObjectInfo, error) bool) bool {
	if err := ctx.Err(); err != nil {
		yield(ObjectInfo{}, err)
		return false
	}
	des, err := retryTransient(func() ([]fs.DirEntry, error) { return os.ReadDir(dir) })
	if err != nil {
		if isNotExist(err) {
			return true // missing, or removed concurrently
		}
		yield(ObjectInfo{}, fmt.Errorf("storage: local list: %w", err))
		return false
	}
	entries := make([]walkEntry, 0, len(des))
	for _, de := range des {
		name := de.Name()
		if name == tmpDirName {
			continue
		}
		e := walkEntry{name: name, sortKey: name, path: filepath.Join(dir, name), isDir: de.IsDir()}
		if de.Type()&fs.ModeSymlink != 0 {
			fi, err := os.Stat(e.path)
			if err != nil || fi.IsDir() {
				continue // dangling, or a link to a directory: not followed
			}
		}
		if e.isDir {
			e.sortKey += "/"
		}
		// Keep entries that can hold keys starting with rest: either the
		// entry's key is under rest, or rest continues inside the entry.
		if !strings.HasPrefix(e.sortKey, rest) && !(e.isDir && strings.HasPrefix(rest, e.sortKey)) {
			continue
		}
		entries = append(entries, e)
	}
	slices.SortFunc(entries, func(a, b walkEntry) int { return strings.Compare(a.sortKey, b.sortKey) })
	for _, e := range entries {
		key := keyPrefix + e.name
		if e.isDir {
			if after != "" && prunedDir(key+"/", after) {
				continue
			}
			sub := ""
			if strings.HasPrefix(rest, e.sortKey) {
				sub = rest[len(e.sortKey):]
			}
			if !l.walk(ctx, e.path, key+"/", sub, after, yield) {
				return false
			}
			continue
		}
		if keyProblem(key) != "" {
			continue
		}
		// Before the stat: a skipped file must cost nothing, which is the
		// whole point of listing from a boundary.
		if key <= after {
			continue
		}
		fi, err := retryTransient(func() (fs.FileInfo, error) { return os.Stat(e.path) })
		if err != nil {
			if isNotExist(err) {
				continue // deleted concurrently
			}
			yield(ObjectInfo{}, fmt.Errorf("storage: local list: %w", err))
			return false
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		if !yield(ObjectInfo{Key: key, Size: fi.Size(), ModTime: fi.ModTime(), ETag: localETag(fi)}, nil) {
			return false
		}
	}
	return true
}

// retryTransient runs read, a read of a folder or of a file's attributes
// for List, until Windows stops refusing it for a moment. It refuses to
// read a folder that another handle holds without sharing (a writer
// working in it, a virus scanner), and a folder or file that a concurrent
// Delete is removing. retryTransient retries those as place retries a
// write. Once a deleted name is gone, read reports that it does not exist.
// A refusal that lasts longer is returned.
func retryTransient[T any](read func() (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		result, err := read()
		if err == nil || attempt >= maxDirRaces || !transientErr(err) {
			return result, err
		}
		dirRetryPause(attempt)
	}
}
