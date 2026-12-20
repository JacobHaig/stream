package editor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"strconv"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Schema inference and execution both open source files. Give them the same
// immutable prefix, counting each file only once against the read budget.
// SampleRead alone checks bytes after a whole file and sets its own file cap.
type previewSource struct {
	storage.Bucket
	files     []storage.ObjectInfo
	data      map[string][]byte
	truncated bool
}

type previewInputs struct {
	folders map[string]*previewSource
	tables  map[string]*previewTable
}

func previewContext(ctx context.Context, doc *Document, budget PreviewBudget, shared []Shared) (context.Context, previewInputs, error) {
	sources := previewInputs{folders: map[string]*previewSource{}, tables: map[string]*previewTable{}}
	open := storage.OpenerFrom(ctx)
	limits := map[string]int{}
	deltaFolders := map[string]bool{}
	for _, node := range doc.Nodes {
		if node.Kind == "read_delta" {
			deltaFolders[node.Field("location")] = true
			continue
		}
		if node.Kind == "read_table" {
			// The planner opens the literal location for the schema. The
			// inspector requests its normalized form for the snapshot. Use
			// the original for both so ./ paths resolve against the project,
			// and #, ? and % in local names never become URL syntax.
			location := node.Field("location")
			// A table read by name is where the pipeline that writes it
			// keeps it.
			for _, table := range shared {
				if TableName(location) && table.Name == location {
					location = table.Location
				}
			}
			source := &previewTable{location: location, limit: budget.MaxBytes}
			for _, key := range []string{location, table.NormalizeLocation(location)} {
				if previous := sources.tables[key]; previous != nil && previous.location != location {
					return nil, previewInputs{}, fmt.Errorf("ambiguous table location %q in preview", key)
				}
				sources.tables[key] = source
			}
			continue
		}
		if node.Kind != "read_files" {
			continue
		}
		folder := node.Field("folder")

		if _, seen := limits[folder]; !seen {
			limits[folder] = 0
		}
		limit, _ := strconv.Atoi(node.Field("max_files"))
		if limit <= 0 {
			continue
		}
		if old := limits[folder]; old == 0 || old > limit {
			limits[folder] = limit
		}
	}

	var lock sync.Mutex
	return storage.WithOpener(ctx, func(ctx context.Context, location string) (storage.Bucket, error) {
		lock.Lock()
		defer lock.Unlock()
		_, files := limits[location]
		// Delta samples its own versioned files and needs the intact transaction log.
		if deltaFolders[location] {
			if files || sources.tables[location] != nil {
				return nil, fmt.Errorf("ambiguous Delta folder %q in preview", location)
			}
			return open(ctx, location)
		}
		if source := sources.tables[location]; source != nil {
			if files {
				return nil, fmt.Errorf("ambiguous table location %q in preview", location)
			}
			if source.Bucket == nil {
				bucket, err := open(ctx, source.location)
				if err != nil {
					return nil, err
				}
				source.Bucket = bucket
			}
			return source, nil
		}
		if source := sources.folders[location]; source != nil {
			return source, nil
		}
		bucket, err := open(ctx, location)
		if err != nil {
			return nil, err
		}
		source := &previewSource{Bucket: bucket, data: map[string][]byte{}}
		remaining := budget.MaxBytes
		fileLimit := budget.Files
		if limit := limits[location]; limit > 0 {
			fileLimit = min(fileLimit, limit)
		}
		for info, err := range bucket.List(ctx, "") {
			if err != nil {
				return nil, err
			}
			// Match the file source's hidden-directory rule.
			hidden := false
			for part := range strings.SplitSeq(info.Key, "/") {
				if strings.HasPrefix(part, ".") || strings.HasPrefix(part, "_") {
					hidden = true
					break
				}
			}
			if hidden {
				continue
			}
			if len(source.files) >= fileLimit || info.Size > remaining {
				if len(source.files) == 0 {
					return nil, fmt.Errorf("%s exceeds the preview budget of %d bytes", info.Key, budget.MaxBytes)
				}
				source.truncated = true
				break
			}
			if info.Size < 0 {
				return nil, fmt.Errorf("unknown size for %s", info.Key)
			}
			reader, err := bucket.Open(ctx, info.Key)
			if err != nil {
				return nil, err
			}
			data, err := io.ReadAll(io.LimitReader(reader, info.Size))
			reader.Close()
			if err != nil {
				return nil, err
			}
			if int64(len(data)) != info.Size {
				return nil, fmt.Errorf("%s changed during preview", info.Key)
			}
			source.files = append(source.files, info)
			source.data[info.Key] = data
			remaining -= info.Size
		}
		sources.folders[location] = source
		return source, nil
	}), sources, nil
}

func (source *previewSource) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for _, info := range source.files {
			if err := ctx.Err(); err != nil {
				yield(storage.ObjectInfo{}, err)
				return
			}
			if strings.HasPrefix(info.Key, prefix) && !yield(info, nil) {
				return
			}
		}
	}
}

func (source *previewSource) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, ok := source.data[key]
	if !ok {
		return nil, storage.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// A snapshot needs the real log, including hidden objects. Limit bytes
// across schema lookup and table.Read, which can need all live files to
// apply retractions even when the inspector requests just one row.
type previewTable struct {
	storage.Bucket
	location     string
	lock         sync.Mutex
	bytes, limit int64
}

func (source *previewTable) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	reader, err := source.Bucket.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	return &tableReader{ReadCloser: reader, source: source, ctx: ctx, key: key}, nil
}

type tableReader struct {
	io.ReadCloser
	source *previewTable
	ctx    context.Context
	key    string
	offset int64
}

func (reader *tableReader) Read(data []byte) (int, error) {
	source := reader.source
	source.lock.Lock()
	defer source.lock.Unlock()
	remaining := source.limit - source.bytes
	if remaining == 0 {
		// An exact fit can still need one final read to discover EOF.
		info, err := source.Stat(reader.ctx, reader.key)
		if err != nil {
			return 0, err
		}
		if info.Size == reader.offset {
			return 0, io.EOF
		}
		return 0, fmt.Errorf("table exceeds the preview budget of %d bytes", source.limit)
	}
	count, err := reader.ReadCloser.Read(data[:min(int64(len(data)), remaining)])
	source.bytes += int64(count)
	reader.offset += int64(count)
	return count, err
}
