package bench

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"time"
)

// RecordSchema is the version of the Record format. Raise it when a field
// changes meaning; readers refuse records of a newer schema.
const RecordSchema = 1

// Record is one stored run of the suite: what ran, on which machine, and
// every sample of every step, so that runs years apart can be compared
// with their ranges. The report command writes one with -save, and the
// compare command reads them.
type Record struct {
	Schema  int           `json:"schema"`
	Time    time.Time     `json:"time"`
	Commit  string        `json:"commit"` // short hash, with "-dirty" when the tree had changes
	Label   string        `json:"label,omitempty"`
	Machine Machine       `json:"machine"`
	Size    Size          `json:"size"`
	Steps   []StepRecord  `json:"steps"`
	Checks  []CheckRecord `json:"checks"`
}

// Machine is where a record ran. Records from different machines do not
// compare.
type Machine struct {
	OS         string `json:"os"`
	Arch       string `json:"arch"`
	CPU        string `json:"cpu"`
	Cores      int    `json:"cores"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	Go         string `json:"go"`
}

// StepRecord is one step of the suite with one sample per run.
type StepRecord struct {
	Key     string   `json:"key"`
	Name    string   `json:"name"`
	Rows    int      `json:"rows"`
	Samples []Sample `json:"samples"`
}

// Sample is one run's measure of a step.
type Sample struct {
	WallNS       int64  `json:"wall_ns"`
	CPUNS        int64  `json:"cpu_ns"`
	AllocBytes   uint64 `json:"alloc_bytes"`
	AllocObjects uint64 `json:"alloc_objects"`
	PeakHeap     uint64 `json:"peak_heap_bytes"`
	GCs          uint64 `json:"gcs"`
}

// CheckRecord is a correctness check; Error is empty when it passed.
type CheckRecord struct {
	Name  string `json:"name"`
	Error string `json:"error,omitempty"`
}

// NewRecord builds the record of repeated runs of the suite. Every run
// must have the same steps.
func NewRecord(reps []*Report, label string) (*Record, error) {
	if len(reps) == 0 {
		return nil, fmt.Errorf("no runs to record")
	}
	rec := &Record{
		Schema: RecordSchema, Time: time.Now().UTC(), Commit: commit(), Label: label,
		Machine: Machine{OS: runtime.GOOS, Arch: runtime.GOARCH, CPU: CPUModel(),
			Cores: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Go: runtime.Version()},
		Size: reps[0].Size,
	}
	for i, res := range reps[0].Results {
		st := StepRecord{Key: res.Key, Name: res.Step, Rows: res.Rows}
		for _, r := range reps {
			if len(r.Results) <= i || r.Results[i].Key != res.Key {
				return nil, fmt.Errorf("runs differ in their steps")
			}
			m := r.Results[i].M
			st.Samples = append(st.Samples, Sample{WallNS: int64(m.Wall), CPUNS: int64(m.CPU),
				AllocBytes: m.AllocBytes, AllocObjects: m.AllocObjects, PeakHeap: m.PeakHeap, GCs: m.GCs})
		}
		rec.Steps = append(rec.Steps, st)
	}
	failed := map[string]string{}
	for _, r := range reps {
		for _, c := range r.Checks {
			if c.Err != nil && failed[c.Name] == "" {
				failed[c.Name] = c.Err.Error()
			}
		}
	}
	for _, c := range reps[0].Checks {
		rec.Checks = append(rec.Checks, CheckRecord{Name: c.Name, Error: failed[c.Name]})
	}
	return rec, nil
}

// FileName is the record's name in a results folder: the date, commit,
// system and size, so that a folder lists runs in time order.
func (r *Record) FileName() string {
	name := fmt.Sprintf("%s-%s-%s-%s-%s", r.Time.Format("2006-01-02T150405Z"), r.Commit, r.Machine.OS, r.Machine.Arch, r.Size.Name)
	if r.Label != "" {
		name += "-" + r.Label
	}
	return name + ".json"
}

// Save writes the record into dir and returns its path.
func (r *Record) Save(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, r.FileName())
	return path, os.WriteFile(path, append(b, '\n'), 0o644)
}

// LoadRecord reads a record that Save wrote.
func LoadRecord(path string) (*Record, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if r.Schema < 1 || r.Schema > RecordSchema {
		return nil, fmt.Errorf("%s: record schema %d, this build reads 1 to %d", path, r.Schema, RecordSchema)
	}
	return &r, nil
}

// Failed reports whether a check of the record failed.
func (r *Record) Failed() bool {
	for _, c := range r.Checks {
		if c.Error != "" {
			return true
		}
	}
	return false
}

// commit names the source the benchmark was built from: the VCS stamp
// of the binary, or else git in the working folder ("go run" does not
// stamp). It is "unknown" when neither says.
func commit() string {
	var rev string
	dirty := false
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
	}
	if rev == "" {
		out, err := exec.Command("git", "rev-parse", "HEAD").Output()
		if err != nil {
			return "unknown"
		}
		rev = strings.TrimSpace(string(out))
		st, err := exec.Command("git", "status", "--porcelain", "--untracked-files=no", "--", "*.go", "go.mod").Output()
		dirty = err == nil && len(strings.TrimSpace(string(st))) > 0
	}
	if len(rev) > 7 {
		rev = rev[:7]
	}
	if dirty {
		rev += "-dirty"
	}
	return rev
}
