package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"sync"
	"time"
)

// Mem is an in-process Bucket backed by a map. It is meant for tests and is
// safe for concurrent use. The zero value is not usable; call NewMem.
type Mem struct {
	mu      sync.RWMutex
	objects map[string]memObject
}

type memObject struct {
	data    []byte // never modified after it is stored
	modTime time.Time
	etag    string
}

// NewMem returns an empty in-memory bucket.
func NewMem() *Mem {
	return &Mem{objects: make(map[string]memObject)}
}

var memBuckets struct {
	sync.Mutex
	m map[string]*Mem
}

// memNamed returns the process-wide bucket for a mem:// URL name.
func memNamed(name string) *Mem {
	memBuckets.Lock()
	defer memBuckets.Unlock()
	if memBuckets.m == nil {
		memBuckets.m = make(map[string]*Mem)
	}
	b, ok := memBuckets.m[name]
	if !ok {
		b = NewMem()
		memBuckets.m[name] = b
	}
	return b
}

func newMemObject(data []byte) memObject {
	sum := md5.Sum(data)
	return memObject{data: data, modTime: time.Now(), etag: hex.EncodeToString(sum[:])}
}

func (o memObject) info(key string) ObjectInfo {
	return ObjectInfo{Key: key, Size: int64(len(o.data)), ModTime: o.modTime, ETag: o.etag}
}

// List implements Bucket. It lists a snapshot taken when iteration starts.
func (m *Mem) List(ctx context.Context, prefix string) iter.Seq2[ObjectInfo, error] {
	return func(yield func(ObjectInfo, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(ObjectInfo{}, err)
			return
		}
		m.mu.RLock()
		infos := make([]ObjectInfo, 0, len(m.objects))
		for k, o := range m.objects {
			if strings.HasPrefix(k, prefix) {
				infos = append(infos, o.info(k))
			}
		}
		m.mu.RUnlock()
		slices.SortFunc(infos, func(a, b ObjectInfo) int { return strings.Compare(a.Key, b.Key) })
		for _, info := range infos {
			if !yield(info, nil) {
				return
			}
		}
	}
}

func (m *Mem) get(ctx context.Context, key string) (memObject, error) {
	if err := ValidateKey(key); err != nil {
		return memObject{}, err
	}
	if err := ctx.Err(); err != nil {
		return memObject{}, err
	}
	m.mu.RLock()
	o, ok := m.objects[key]
	m.mu.RUnlock()
	if !ok {
		return memObject{}, fmt.Errorf("storage: mem %q: %w", key, ErrNotExist)
	}
	return o, nil
}

// Open implements Bucket.
func (m *Mem) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	o, err := m.get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(o.data)), nil
}

// OpenRange implements RangeOpener. It slices the stored bytes, which are
// never modified after they are stored, so nothing is copied or skipped.
func (mem *Mem) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ValidateRange(offset, length); err != nil {
		return nil, err
	}
	object, err := mem.get(ctx, key)
	if err != nil {
		return nil, err
	}
	if offset >= int64(len(object.data)) {
		return emptyReader(), nil
	}
	data := object.data[offset:]
	if length < int64(len(data)) {
		data = data[:length]
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// Stat implements Bucket.
func (m *Mem) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	o, err := m.get(ctx, key)
	if err != nil {
		return ObjectInfo{}, err
	}
	return o.info(key), nil
}

func (m *Mem) read(ctx context.Context, key string, r io.Reader) (memObject, error) {
	if err := ValidateKey(key); err != nil {
		return memObject{}, err
	}
	data, err := readAll(ctx, r)
	if err != nil {
		return memObject{}, fmt.Errorf("storage: mem put %q: %w", key, err)
	}
	return newMemObject(data), nil
}

// Put implements Bucket.
func (m *Mem) Put(ctx context.Context, key string, r io.Reader) error {
	o, err := m.read(ctx, key, r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.objects[key] = o
	m.mu.Unlock()
	return nil
}

// PutIfAbsent implements Bucket.
func (m *Mem) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	o, err := m.read(ctx, key, r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; ok {
		return fmt.Errorf("storage: mem %q: %w", key, ErrExists)
	}
	m.objects[key] = o
	return nil
}

// Delete implements Bucket.
func (m *Mem) Delete(ctx context.Context, key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}
