package storage

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/drive"
)

// largeDir is how many entries a directory must hold for List to keep its
// entries between calls. A service keeps one folder per pipeline under its
// checkpoints, and every check of every pipeline lists below that folder,
// so with 10,000 pipelines each check read 10,000 names to find one of
// them. Smaller directories are read each time, as reading them is cheap
// and caching them would add a stat to every listing.
const largeDir = 1024

// maxCachedDirs bounds how many large directories are kept, so that the
// cache cannot grow without end in a process that lists many of them.
const maxCachedDirs = 64

// cachedDir is the sorted entries of one large directory, and the
// modification time the directory had when they were read.
type cachedDir struct {
	mod     int64
	entries []walkEntry // sorted by sortKey, without tmpDirName
}

// dirCache holds the entries of large directories, by absolute path. It is
// shared by every Local, because a caller can open a new bucket for each
// call, as the checks of a service do.
var dirCache struct {
	lock sync.Mutex
	dirs map[string]cachedDir
}

// cachedEntries returns the entries of dir that can hold keys starting with
// rest, sorted by sortKey, when the cache holds dir and dir has not changed
// since. A file system updates a directory's modification time when an
// entry is added or removed, which is the rule Local.Revision relies on
// too, and the cache only keeps entries whose read began at least
// revisionGuard after that time, so no later change can carry the same
// time.
func cachedEntries(dir, rest string) ([]walkEntry, bool) {
	dirCache.lock.Lock()
	cached, found := dirCache.dirs[dir]
	dirCache.lock.Unlock()
	if !found {
		return nil, false
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || info.ModTime().UnixNano() != cached.mod {
		dirCache.lock.Lock()
		delete(dirCache.dirs, dir)
		dirCache.lock.Unlock()
		return nil, false
	}
	return matchingEntries(cached.entries, rest), true
}

// matchingEntries returns the entries of a sorted list that can hold keys
// starting with rest: an entry whose key starts with rest, or the folder
// that rest continues inside. It finds them by binary search, so that one
// pipeline's folder is found among thousands without reading them all.
func matchingEntries(sorted []walkEntry, rest string) []walkEntry {
	if rest == "" {
		return sorted
	}
	compare := func(entry walkEntry, target string) int { return strings.Compare(entry.sortKey, target) }
	var matched []walkEntry
	// The folder that rest continues inside: its key is rest up to and
	// including the first slash. It sorts before every key that starts
	// with rest, so it comes first.
	if slash := strings.IndexByte(rest, '/'); slash >= 0 && slash < len(rest)-1 {
		if index, found := slices.BinarySearchFunc(sorted, rest[:slash+1], compare); found && sorted[index].isDir {
			matched = append(matched, sorted[index])
		}
	}
	start, _ := slices.BinarySearchFunc(sorted, rest, compare)
	for index := start; index < len(sorted) && strings.HasPrefix(sorted[index].sortKey, rest); index++ {
		matched = append(matched, sorted[index])
	}
	return matched
}

// rememberEntries keeps the sorted entries of dir, read starting at
// readStart, if dir is large, holds no symbolic link (whose target can
// change without the directory changing), last changed at least
// revisionGuard before the read began, and is not on a network drive,
// whose times come through a cache that may not show another machine's
// change.
//
// The time is checked against the start of the read, not against now: a
// change made after the read began stamps the directory at or after that
// start, less one tick of the file system's clock. A process that stalls
// between the read and this stat for longer than revisionGuard would
// otherwise take that change's time as settled and keep entries that do
// not hold it.
func rememberEntries(dir string, entries []walkEntry, hasLinks bool, readStart time.Time) {
	if len(entries) < largeDir || hasLinks {
		return
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || !info.ModTime().Before(readStart.Add(-revisionGuard)) {
		return
	}
	if _, kind, _ := drive.KindAt(dir); kind == drive.Network {
		return
	}
	dirCache.lock.Lock()
	defer dirCache.lock.Unlock()
	if dirCache.dirs == nil {
		dirCache.dirs = map[string]cachedDir{}
	}
	if len(dirCache.dirs) >= maxCachedDirs {
		for path := range dirCache.dirs {
			delete(dirCache.dirs, path)
			break
		}
	}
	dirCache.dirs[dir] = cachedDir{mod: info.ModTime().UnixNano(), entries: entries}
}

// readDir reads a directory's entries; a test replaces it to change the
// directory between the read and what follows.
var readDir = os.ReadDir

// readEntries reads the entries of dir that can hold keys starting with
// rest, sorted by sortKey. It reads a large directory once and then from
// the cache until the directory changes.
func readEntries(dir, rest string) ([]walkEntry, error) {
	if entries, found := cachedEntries(dir, rest); found {
		return entries, nil
	}
	readStart := time.Now()
	dirEntries, err := retryTransient(func() ([]fs.DirEntry, error) { return readDir(dir) })
	if err != nil {
		return nil, err
	}
	all := make([]walkEntry, 0, len(dirEntries))
	hasLinks := false
	for _, dirEntry := range dirEntries {
		name := dirEntry.Name()
		if name == tmpDirName {
			continue
		}
		entry := walkEntry{name: name, sortKey: name, path: filepath.Join(dir, name), isDir: dirEntry.IsDir()}
		if dirEntry.Type()&fs.ModeSymlink != 0 {
			hasLinks = true
			info, err := os.Stat(entry.path)
			if err != nil || info.IsDir() {
				continue // dangling, or a link to a directory: not followed
			}
		}
		if entry.isDir {
			entry.sortKey += "/"
		}
		all = append(all, entry)
	}
	slices.SortFunc(all, func(left, right walkEntry) int { return strings.Compare(left.sortKey, right.sortKey) })
	rememberEntries(dir, all, hasLinks, readStart)
	return matchingEntries(all, rest), nil
}
