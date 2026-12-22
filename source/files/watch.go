//go:build darwin || linux

package files

import (
	"os"
	"runtime"
	"sync"

	"github.com/uhstray-io/stream/internal/drive"
	"github.com/uhstray-io/stream/storage"
)

// Local.Revision cannot vouch for a directory in the two seconds after
// a write. On a busy flat landing that can mean every poll. Arm a watch
// before listing, never after. Any event (including an overflow) spends
// this token for good, even if two listings finish in the opposite order.
type folderWatch struct {
	mutex   sync.Mutex
	cleanup runtime.Cleanup
	root    *os.File
	info    os.FileInfo
	events  *os.File
}

// Leave room for readers and writers even with thousands of sources.
var watchSlots = make(chan struct{}, 64)

func watchFlat(bucket storage.Bucket) *folderWatch {
	local, ok := bucket.(*storage.Local)
	if !ok {
		return nil
	}
	select {
	case watchSlots <- struct{}{}:
	default:
		return nil
	}
	watch := openWatch(local.Root())
	if watch == nil {
		<-watchSlots
	}
	return watch
}

func openWatch(path string) *folderWatch {
	// Only a confirmed local drive can report all directory events.
	// Network shares and unknown drives (including FUSE) cannot.
	_, kind, err := drive.KindAt(path)
	if err != nil || kind != drive.Local && kind != drive.Memory {
		return nil
	}
	watch := new(folderWatch)
	watch.root, err = os.Open(path)
	if err != nil {
		return nil
	}
	watch.info, err = watch.root.Stat()
	if err == nil {
		watch.events = watchChanges(watch.root)
	}
	if watch.events == nil {
		watch.root.Close()
		return nil
	}
	// A root watch cannot see a file added to an existing subfolder,
	// even an empty one. Use the normal partition seals in that case.
	entries, err := watch.root.ReadDir(-1)
	if err == nil {
		for _, entry := range entries {
			if !ignored(entry.Name()) && (entry.IsDir() || entry.Type()&os.ModeSymlink != 0) {
				watch.events.Close()
				watch.root.Close()
				return nil
			}
		}
		watch.cleanup = runtime.AddCleanup(watch, releaseWatch, [2]*os.File{watch.root, watch.events})
		return watch
	}
	watch.events.Close()
	watch.root.Close()
	return nil
}

func releaseWatch(files [2]*os.File) {
	files[1].Close()
	files[0].Close()
	<-watchSlots
}

func (watch *folderWatch) close() {
	watch.cleanup.Stop()
	releaseWatch([2]*os.File{watch.root, watch.events})
	watch.root = nil
}

func (watch *folderWatch) unchanged() bool {
	watch.mutex.Lock()
	defer watch.mutex.Unlock()
	if watch.root == nil {
		return false
	}
	info, err := os.Stat(watch.root.Name())
	if err == nil && os.SameFile(info, watch.info) && info.ModTime().Equal(watch.info.ModTime()) && quiet(watch.events) {
		return true
	}
	watch.close()
	return false
}
