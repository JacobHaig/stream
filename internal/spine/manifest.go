package spine

import (
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

// Manifest names the runs of each level at one epoch. It is the whole
// checkpoint: the runs it names are already on disk and never change, so
// nothing else is written and nothing is copied.
type Manifest struct {
	Version int     `json:"version"`
	Epoch   uint64  `json:"epoch"`
	Groups  int     `json:"groups"`
	Levels  []Level `json:"levels"`
}

// Level is one level of runs, oldest first.
type Level struct {
	Level int      `json:"level"`
	Runs  []RunRef `json:"runs"`
}

// RunRef names one run file and what it holds.
type RunRef struct {
	File    string `json:"file"`
	Lo      int    `json:"lo"`
	Hi      int    `json:"hi"`
	Bytes   int64  `json:"bytes"`
	Entries int64  `json:"entries"`
}

const (
	manifestVersion = 1
	manifestPrefix  = "manifest-"
	manifestSuffix  = ".json"
	runsDir         = "runs"
)

// Entries is the number of entries the manifest's runs hold together.
func (m *Manifest) Entries() int64 {
	var n int64
	for _, l := range m.Levels {
		for _, r := range l.Runs {
			n += r.Entries
		}
	}
	return n
}

// Bytes is the size of the manifest's runs: the size of the checkpoint.
func (m *Manifest) Bytes() int64 {
	var n int64
	for _, l := range m.Levels {
		for _, r := range l.Runs {
			n += r.Bytes
		}
	}
	return n
}

func manifestName(epoch uint64) string {
	return fmt.Sprintf("%s%020d%s", manifestPrefix, epoch, manifestSuffix)
}

func manifestEpoch(name string) (uint64, bool) {
	s, ok := strings.CutPrefix(name, manifestPrefix)
	if !ok {
		return 0, false
	}
	s, ok = strings.CutSuffix(s, manifestSuffix)
	if !ok {
		return 0, false
	}
	e, err := strconv.ParseUint(s, 10, 64)
	return e, err == nil
}

// writeManifest writes the manifest of an epoch and makes it durable. The
// file is eight hex digits of crc32c, a newline, then the JSON, so a torn
// write is recognised and the previous manifest is used instead. No rename
// is needed, which matters because a rename is not atomic everywhere.
func writeManifest(dir string, m *Manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	out := fmt.Appendf(nil, "%08x\n", crc32.Checksum(body, castagnoli))
	out = append(out, body...)
	path := filepath.Join(dir, manifestName(m.Epoch))
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(out); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// readManifest reads one manifest file and checks its checksum.
func readManifest(dir, name string) (*Manifest, error) {
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	nl := slices.Index(data, '\n')
	if nl != 8 {
		return nil, fmt.Errorf("%w: %s: no checksum line", ErrFormat, name)
	}
	want, err := strconv.ParseUint(string(data[:8]), 16, 32)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: bad checksum line", ErrFormat, name)
	}
	body := data[nl+1:]
	if crc32.Checksum(body, castagnoli) != uint32(want) {
		return nil, fmt.Errorf("%w: %s: checksum", ErrFormat, name)
	}
	var m Manifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrFormat, name, err)
	}
	if m.Version != manifestVersion {
		return nil, fmt.Errorf("%w: %s: version %d, want %d", ErrFormat, name, m.Version, manifestVersion)
	}
	return &m, nil
}

// manifestNames lists the manifest files of a spine, oldest epoch first.
func manifestNames(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	type named struct {
		epoch uint64
		name  string
	}
	var found []named
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		if epoch, ok := manifestEpoch(e.Name()); ok {
			found = append(found, named{epoch, e.Name()})
		}
	}
	slices.SortFunc(found, func(a, b named) int { return int(a.epoch) - int(b.epoch) })
	out := make([]string, len(found))
	for i, f := range found {
		out[i] = f.name
	}
	return out, nil
}

// latestManifest returns the newest manifest whose checksum is good and
// whose runs are all present with the size it records. That is the state of
// the last epoch that completed: a crash during a checkpoint leaves either
// a manifest that does not parse or runs that are missing, and the epoch
// before it is read instead.
func latestManifest(dir string) (*Manifest, error) {
	names, err := manifestNames(dir)
	if err != nil {
		return nil, err
	}
	for i := len(names) - 1; i >= 0; i-- {
		m, err := readManifest(dir, names[i])
		if err != nil {
			continue
		}
		if runsPresent(dir, m) {
			return m, nil
		}
	}
	return nil, nil
}

func runsPresent(dir string, m *Manifest) bool {
	for _, l := range m.Levels {
		for _, r := range l.Runs {
			st, err := os.Stat(filepath.Join(dir, runsDir, r.File))
			if err != nil || st.Size() != r.Bytes {
				return false
			}
		}
	}
	return true
}

// syncDir makes a directory's entries durable. Windows does not let a
// directory be opened for sync, and does not need it.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		if runtime.GOOS == "windows" {
			return nil
		}
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil && runtime.GOOS != "windows" {
		return err
	}
	return nil
}
