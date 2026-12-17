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

func previewContext(ctx context.Context, doc *Document, wanted map[string]bool, budget PreviewBudget) (context.Context, map[string]*previewSource) {
	open := storage.OpenerFrom(ctx)
	limits := map[string]int{}
	for _, node := range doc.Nodes {
		if node.Kind != "read_files" || !wanted[node.NodeID] {
			continue
		}
		folder := node.Field("folder")
		limit, _ := strconv.Atoi(node.Field("max_files"))
		if limit <= 0 {
			continue
		}
		if old := limits[folder]; old == 0 || old > limit {
			limits[folder] = limit
		}
	}
	sources := map[string]*previewSource{}
	var lock sync.Mutex
	return storage.WithOpener(ctx, func(ctx context.Context, location string) (storage.Bucket, error) {
		lock.Lock()
		defer lock.Unlock()
		if source := sources[location]; source != nil {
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
		sources[location] = source
		return source, nil
	}), sources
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
