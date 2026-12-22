package deltacopy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

// # Snapshot files
//
// A snapshot, _stream/snapshot-<v>.json, is the log replayed to v, as JSON
// lines, so that it is written and read a line at a time:
//
//	{"format":2,"version":<v>,"protocol":...,"metaData":...,"txns":[...]}
//	{"add":{"path":...,"size":...,"modificationTime":...,"dataChange":...,"stats":...}}
//	{"remove":{"path":...,"deletionTimestamp":...,"dataChange":...,"extendedFileMetadata":...,"size":...}}
//	{"end":<files>}
//
// The header has the protocol, the metaData and the txns; then one line
// per file, a live file or a tombstone, sorted by path, with no path
// twice; then the end line, which counts the files. A file that is short
// of its end line, out of order or with a field this package does not
// write is refused: the clean-up deletes what the snapshot does not name,
// so it must name every file. The file lines are written and read here,
// not by encoding/json, so that a line costs no allocation.

// snapshotHeader is the first line of a snapshot.
type snapshotHeader struct {
	Format   int             `json:"format"`
	Version  int64           `json:"version"`
	Protocol *protocolAction `json:"protocol"`
	MetaData *metaDataAction `json:"metaData"`
	Txns     []txnAction     `json:"txns"`
}

// fileAction is one file of a snapshot: a live file (an add) or a
// tombstone (a remove), with the fields a checkpoint keeps. A reader
// reuses one from line to line.
type fileAction struct {
	remove            bool
	path              []byte
	partitionValues   map[string]string // nil when empty, as the copy writes it
	size              int64
	hasSize           bool // an add always has one
	modificationTime  int64
	deletionTimestamp int64
	hasDeletion       bool
	dataChange        bool
	stats             []byte
	hasStats          bool
	extended          bool
	hasExtended       bool
}

func (file *fileAction) reset(remove bool) {
	path, stats := file.path[:0], file.stats[:0]
	*file = fileAction{remove: remove, path: path, stats: stats}
}

// expired reports whether file is a tombstone of a file removed before
// cutoff (Unix milliseconds): no version still kept reads it.
func (file *fileAction) expired(cutoff int64) bool {
	return file.remove && file.deletedAt() < cutoff
}

// deletedAt is when the commit that removed the file was written, in
// Unix milliseconds; 0 when the action does not say.
func (file *fileAction) deletedAt() int64 {
	if !file.hasDeletion {
		return 0
	}
	return file.deletionTimestamp
}

// addFile is the file of an add action of the log.
func addFile(add *addAction) *fileAction {
	file := &fileAction{path: []byte(add.Path), partitionValues: add.PartitionValues, size: add.Size, hasSize: true,
		modificationTime: add.ModificationTime, dataChange: add.DataChange}
	if add.Stats != nil {
		file.stats, file.hasStats = []byte(*add.Stats), true
	}
	return file
}

// removeFile is the file of a remove action of the log.
func removeFile(remove *removeAction) *fileAction {
	file := &fileAction{remove: true, path: []byte(remove.Path), partitionValues: remove.PartitionValues, dataChange: remove.DataChange}
	if remove.DeletionTimestamp != nil {
		file.deletionTimestamp, file.hasDeletion = *remove.DeletionTimestamp, true
	}
	if remove.ExtendedFileMetadata != nil {
		file.extended, file.hasExtended = *remove.ExtendedFileMetadata, true
	}
	if remove.Size != nil {
		file.size, file.hasSize = *remove.Size, true
	}
	return file
}

// appendLine appends the file's line of a snapshot, with its line end.
func (file *fileAction) appendLine(out []byte) []byte {
	field := func(name string) { out = append(append(append(out, ',', '"'), name...), '"', ':') }
	text := func(value []byte) { out, _ = jsontext.AppendQuote(out, value) } // a path is UTF-8
	if file.remove {
		out = append(out, `{"remove":{"path":`...)
		text(file.path)
		if file.hasDeletion {
			field("deletionTimestamp")
			out = strconv.AppendInt(out, file.deletionTimestamp, 10)
		}
		field("dataChange")
		out = strconv.AppendBool(out, file.dataChange)
		if file.hasExtended {
			field("extendedFileMetadata")
			out = strconv.AppendBool(out, file.extended)
		}
		out = file.appendPartitions(out)
		if file.hasSize {
			field("size")
			out = strconv.AppendInt(out, file.size, 10)
		}
		return append(out, "}}\n"...)
	}
	out = append(out, `{"add":{"path":`...)
	text(file.path)
	out = file.appendPartitions(out)
	field("size")
	out = strconv.AppendInt(out, file.size, 10)
	field("modificationTime")
	out = strconv.AppendInt(out, file.modificationTime, 10)
	field("dataChange")
	out = strconv.AppendBool(out, file.dataChange)
	if file.hasStats {
		field("stats")
		text(file.stats)
	}
	return append(out, "}}\n"...)
}

// appendPartitions appends the partitionValues field, when there are
// partition values.
func (file *fileAction) appendPartitions(out []byte) []byte {
	if len(file.partitionValues) == 0 {
		return out
	}
	out = append(out, `,"partitionValues":{`...)
	for index, key := range slices.Sorted(maps.Keys(file.partitionValues)) {
		if index > 0 {
			out = append(out, ',')
		}
		out, _ = jsontext.AppendQuote(out, key)
		out = append(out, ':')
		out, _ = jsontext.AppendQuote(out, file.partitionValues[key])
	}
	return append(out, '}')
}

// snapshotReader reads a snapshot a line at a time. It passes over the
// tombstones that expired before its cutoff.
type snapshotReader struct {
	key     string
	body    io.Closer
	decoder *jsontext.Decoder
	header  snapshotHeader
	cutoff  int64
	file    fileAction // the file read last
	name    []byte     // the field name read last
	last    []byte     // the path of the file read last
	files   int64      // lines read, expired or not
	done    bool
}

// openSnapshot opens the snapshot of version and reads its header.
func openSnapshot(ctx context.Context, bucket storage.Bucket, version, cutoff int64) (*snapshotReader, error) {
	key := snapshotKey(version)
	body, err := bucket.Open(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	snapshot := &snapshotReader{key: key, body: body, cutoff: cutoff}
	if err := snapshot.readHeader(bufio.NewReaderSize(body, 64<<10), version); err != nil {
		body.Close()
		return nil, err
	}
	return snapshot, nil
}

// readHeader checks the format before it reads the header: a snapshot of
// another format may be one line as long as the whole file.
func (snapshot *snapshotReader) readHeader(body *bufio.Reader, version int64) error {
	const prefix = `{"format":`
	head, _ := body.Peek(len(prefix) + 20)
	digits, isSnapshot := strings.CutPrefix(string(head), prefix)
	if !isSnapshot {
		return fmt.Errorf("%s is not a snapshot of the copy: delete the copy and stream writes it again", snapshot.key)
	}
	if end := strings.IndexFunc(digits, func(char rune) bool { return char < '0' || char > '9' }); end >= 0 {
		digits = digits[:end]
	}
	if format, err := strconv.Atoi(digits); err != nil || format != snapshotFormat {
		return fmt.Errorf("%s is in format %s, and this stream reads format %d: delete the copy and stream writes it again",
			snapshot.key, digits, snapshotFormat)
	}
	snapshot.decoder = jsontext.NewDecoder(body)
	line, err := snapshot.decoder.ReadValue()
	if err != nil {
		return snapshot.problem(err)
	}
	if err := json.Unmarshal(line, &snapshot.header); err != nil {
		return snapshot.problem(err)
	}
	if snapshot.header.Version != version {
		return fmt.Errorf("%s holds version %d", snapshot.key, snapshot.header.Version)
	}
	return nil
}

func (snapshot *snapshotReader) problem(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%s ends before its end line: delete the copy and stream writes it again", snapshot.key)
	}
	return fmt.Errorf("read %s: %w", snapshot.key, err)
}

// next returns the next file of the snapshot that has not expired; false
// at the end, once the end line has counted every file. The file is the
// reader's, and valid until the next call.
func (snapshot *snapshotReader) next() (*fileAction, bool, error) {
	for !snapshot.done {
		end, isEnd, err := snapshot.readLine()
		if err != nil {
			return nil, false, err
		}
		if isEnd {
			if end != snapshot.files {
				return nil, false, fmt.Errorf("%s holds %d files and counts %d", snapshot.key, snapshot.files, end)
			}
			snapshot.done = true
			break
		}
		if !snapshot.file.expired(snapshot.cutoff) {
			return &snapshot.file, true, nil
		}
	}
	return nil, false, nil
}

// readLine reads one line after the header into snapshot.file, or the
// end line.
func (snapshot *snapshotReader) readLine() (end int64, isEnd bool, err error) {
	decoder := snapshot.decoder
	if err := snapshot.expect('{'); err != nil {
		return 0, false, err
	}
	if err := snapshot.readName(); err != nil {
		return 0, false, err
	}
	switch string(snapshot.name) {
	case "end":
		raw, err := decoder.ReadValue()
		if err != nil {
			return 0, false, snapshot.problem(err)
		}
		if end, err = parseLong(raw); err != nil {
			return 0, false, fmt.Errorf("%s: the end line: %w", snapshot.key, err)
		}
		isEnd = true
	case "add", "remove":
		file := &snapshot.file
		file.reset(string(snapshot.name) == "remove")
		if err := snapshot.expect('{'); err != nil {
			return 0, false, err
		}
		for decoder.PeekKind() == '"' {
			if err := snapshot.readName(); err != nil {
				return 0, false, err
			}
			raw, err := decoder.ReadValue()
			if err != nil {
				return 0, false, snapshot.problem(err)
			}
			if err := file.set(snapshot.name, raw); err != nil {
				return 0, false, fmt.Errorf("%s: line %d: %w", snapshot.key, snapshot.files+2, err)
			}
		}
		if err := snapshot.expect('}'); err != nil {
			return 0, false, err
		}
		if len(file.path) == 0 || (!file.remove && !file.hasSize) {
			return 0, false, fmt.Errorf("%s: line %d has no path or size", snapshot.key, snapshot.files+2)
		}
		if snapshot.files > 0 && bytes.Compare(file.path, snapshot.last) <= 0 {
			return 0, false, fmt.Errorf("%s: %s is out of order", snapshot.key, file.path)
		}
		snapshot.last = append(snapshot.last[:0], file.path...)
		snapshot.files++
	default:
		return 0, false, fmt.Errorf("%s: line %d is not an add, a remove or the end", snapshot.key, snapshot.files+2)
	}
	return end, isEnd, snapshot.expect('}')
}

func (snapshot *snapshotReader) expect(kind jsontext.Kind) error {
	token, err := snapshot.decoder.ReadToken()
	if err != nil {
		return snapshot.problem(err)
	}
	if token.Kind() != kind {
		return fmt.Errorf("%s: line %d: want %v, have %v", snapshot.key, snapshot.files+2, kind, token.Kind())
	}
	return nil
}

func (snapshot *snapshotReader) readName() error {
	raw, err := snapshot.decoder.ReadValue()
	if err != nil {
		return snapshot.problem(err)
	}
	if snapshot.name, err = jsontext.AppendUnquote(snapshot.name[:0], raw); err != nil {
		return fmt.Errorf("%s: %w", snapshot.key, err)
	}
	return nil
}

// set reads one field of a file line.
func (file *fileAction) set(name []byte, raw jsontext.Value) error {
	var err error
	switch string(name) {
	case "path":
		file.path, err = text(file.path[:0], raw)
	case "partitionValues":
		if raw.Kind() != '{' {
			return fmt.Errorf("partitionValues is not an object")
		}
		if string(raw) != "{}" {
			err = json.Unmarshal(raw, &file.partitionValues)
		}
	case "size":
		file.size, err = parseLong(raw)
		file.hasSize = true
	case "modificationTime":
		file.modificationTime, err = parseLong(raw)
	case "deletionTimestamp":
		file.deletionTimestamp, err = parseLong(raw)
		file.hasDeletion = true
	case "dataChange":
		file.dataChange, err = parseFlag(raw)
	case "extendedFileMetadata":
		file.extended, err = parseFlag(raw)
		file.hasExtended = true
	case "stats":
		file.stats, err = text(file.stats[:0], raw)
		file.hasStats = true
	default:
		return fmt.Errorf("a file has a field %q", name)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func text(out []byte, raw jsontext.Value) ([]byte, error) {
	if raw.Kind() != '"' {
		return out, fmt.Errorf("not a string")
	}
	return jsontext.AppendUnquote(out, raw)
}

// parseLong reads a JSON whole number.
func parseLong(raw jsontext.Value) (int64, error) {
	digits, negative := []byte(raw), false
	if len(digits) > 0 && digits[0] == '-' {
		digits, negative = digits[1:], true
	}
	if len(digits) == 0 {
		return 0, fmt.Errorf("%s is not a whole number", raw)
	}
	var value uint64
	for _, digit := range digits {
		if digit < '0' || digit > '9' || value > (math.MaxUint64-9)/10 {
			return 0, fmt.Errorf("%s is not a whole number", raw)
		}
		value = value*10 + uint64(digit-'0')
	}
	switch {
	case !negative && value <= math.MaxInt64:
		return int64(value), nil
	case negative && value <= 1<<63:
		return int64(-value), nil
	}
	return 0, fmt.Errorf("%s is out of range", raw)
}

func parseFlag(raw jsontext.Value) (bool, error) {
	switch string(raw) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, fmt.Errorf("%s is not true or false", raw)
}

func (snapshot *snapshotReader) Close() error { return snapshot.body.Close() }

// writeSnapshot writes the snapshot of header: the files of previous (nil
// for none) with changed in their place, by path, less the tombstones
// that expired before cutoff. paths are the keys of changed, sorted.
func writeSnapshot(out io.Writer, header snapshotHeader, previous *snapshotReader, changed map[string]*fileAction, paths []string, cutoff int64) error {
	line, err := json.Marshal(header)
	if err != nil {
		return err
	}
	if _, err := out.Write(append(line, '\n')); err != nil {
		return err
	}
	files := int64(0)
	write := func(file *fileAction) error {
		if file.expired(cutoff) {
			return nil
		}
		files++
		line = file.appendLine(line[:0])
		_, err := out.Write(line)
		return err
	}
	next := 0
	for previous != nil {
		file, more, err := previous.next()
		if err != nil {
			return err
		}
		if !more {
			break
		}
		for ; next < len(paths) && paths[next] <= string(file.path); next++ {
			if paths[next] == string(file.path) {
				file = changed[paths[next]]
				continue
			}
			if err := write(changed[paths[next]]); err != nil {
				return err
			}
		}
		if err := write(file); err != nil {
			return err
		}
	}
	for ; next < len(paths); next++ {
		if err := write(changed[paths[next]]); err != nil {
			return err
		}
	}
	line = strconv.AppendInt(append(line[:0], `{"end":`...), files, 10)
	_, err = out.Write(append(line, "}\n"...))
	return err
}
