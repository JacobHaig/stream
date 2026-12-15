package observe

import (
	"context"
	"encoding/json"
	"io"
	"strconv"

	"github.com/uhstray-io/stream/storage"
)

// The checkpoint itself is read with engine.ReadCheckpoint. This file only
// reads the source offsets it holds, for display.

func readAll(ctx context.Context, b storage.Bucket, key string) ([]byte, error) {
	rc, err := b.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// offsetInfo describes an opaque source offset: the files source's
// {"read": n, "recent": [...]} and the table feed's {"version": n}.
// Unknown offsets give ok == false.
type offsetInfo struct {
	Files   int64 // files processed (files sources)
	Version int64 // table version (table sources)
	Unit    string
}

// parseOffset reads the known offset encodings. A files offset written
// before the read watermark lists every file it read ({"files": [...]});
// one written since counts them ({"read": n}).
func parseOffset(off []byte) (offsetInfo, bool) {
	if len(off) == 0 {
		return offsetInfo{}, true
	}
	var o struct {
		Read    *int64             `json:"read"`
		Recent  *[]json.RawMessage `json:"recent"`
		Files   *[]json.RawMessage `json:"files"`
		Version *int64             `json:"version"`
	}
	if json.Unmarshal(off, &o) != nil {
		return offsetInfo{}, false
	}
	switch {
	case o.Read != nil:
		return offsetInfo{Files: *o.Read, Unit: "files"}, true
	case o.Recent != nil:
		return offsetInfo{Files: int64(len(*o.Recent)), Unit: "files"}, true
	case o.Files != nil:
		return offsetInfo{Files: int64(len(*o.Files)), Unit: "files"}, true
	case o.Version != nil:
		return offsetInfo{Version: *o.Version, Unit: "versions"}, true
	}
	return offsetInfo{}, false
}

// Backlog returns how many files or versions lie between two offsets of a
// source, from (committed) to latest (available now); ok is false when the
// offsets are not a known encoding.
func Backlog(from, latest []byte) (n int64, unit string, ok bool) {
	f, ok1 := parseOffset(from)
	l, ok2 := parseOffset(latest)
	if !ok1 || !ok2 {
		return 0, "", false
	}
	unit = l.Unit
	if unit == "" {
		unit = f.Unit
	}
	switch unit {
	case "files":
		return max(l.Files-f.Files, 0), unit, true
	case "versions":
		return max(l.Version-f.Version, 0), unit, true
	}
	return 0, "", true
}

// DescribeOffset returns "12 files", "version 7", "start" or "".
func DescribeOffset(off []byte) string {
	if len(off) == 0 {
		return "start"
	}
	o, ok := parseOffset(off)
	if !ok {
		return ""
	}
	switch o.Unit {
	case "files":
		if o.Files == 1 {
			return "1 file"
		}
		return strconv.FormatInt(o.Files, 10) + " files"
	case "versions":
		return "version " + strconv.FormatInt(o.Version, 10)
	}
	return ""
}
