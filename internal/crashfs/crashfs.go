// Package crashfs records every write a program makes to a bucket and
// rebuilds the store as a crash would have left it.
//
// A Store is an in-memory object store behind crash://<id>/<prefix> URLs,
// so the engine, the table package and file sources reach it the way they
// reach a real location. It says it joins sync groups, as a local bucket
// does, so the code under test takes the same path it takes on disk.
//
// Every Put, PutIfAbsent and Delete that changes the store is appended to
// a journal with the write mode its context asked for (see
// storage.WriteMode). Image(n, model) builds a new Store from the first n
// entries of that journal, under one of two models:
//
//   - Kill: the process died. Every write that returned is there, whole:
//     the operating system still had the data and wrote it out. This is
//     what a SIGKILL or TerminateProcess leaves.
//   - PowerLoss: the machine lost power or the kernel died. A write is
//     there only if the storage contract says so: a durable write always,
//     an ordered write always (it is whole or absent, and this journal
//     only holds writes that returned), and a deferred one only when a
//     later ordered write of the run covers it. A best-effort write is
//     never kept. Lost writes are dropped, or cut in half if tear is set,
//     which is the other thing the contract allows.
//
// PowerLoss is the stronger test and the only one that says anything about
// a machine losing power. Kill is the weaker one, and is what the repo's
// process-kill tests cover.
package crashfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Kind is the kind of a recorded operation.
type Kind int

const (
	OpPut Kind = iota
	OpPutIfAbsent
	OpDelete
)

func (kind Kind) String() string {
	switch kind {
	case OpPut:
		return "put"
	case OpPutIfAbsent:
		return "put-if-absent"
	}
	return "delete"
}

// Op is one recorded change to the store.
type Op struct {
	Seq  int    // 1-based position in the journal
	Kind Kind   //
	Key  string // the key, with the bucket prefix the writer used
	Mode string // storage.WriteMode of the context that made it
	Data []byte // what Put or PutIfAbsent stored
	// ModTime is when the object was written. A crash does not change
	// the modification times of the objects that survive it, so an image
	// gives each one back: a file source orders its input by them, so a
	// store whose times were all reset would be a different input, not
	// the same one after a crash.
	ModTime time.Time
}

// String describes an op in one line, for a trace of an epoch.
func (operation Op) String() string {
	return fmt.Sprintf("%3d %-13s %-11s %s (%d bytes)", operation.Seq, operation.Kind, operation.Mode, operation.Key, len(operation.Data))
}

// Model is how a crash image loses writes.
type Model int

const (
	// Kill keeps every write that returned.
	Kill Model = iota
	// PowerLoss keeps only the writes the storage contract guarantees.
	PowerLoss
)

func (model Model) String() string {
	if model == Kill {
		return "kill"
	}
	return "power-loss"
}

// Store is an in-memory object store that records what is written to it.
type Store struct {
	host string

	mutex   sync.Mutex
	objects map[string]object
	ops     []Op
	off     bool // recording is off while an image is being built
	fail    func(key string) error
}

// FailWrites makes every write first call f with the key it is about to
// write; a non-nil result is returned instead and nothing is stored. It is
// how a test injects a write that fails the way a device sync does, which
// no crash image can reach: a crash stops the process, while a failed sync
// leaves it running with writes it believes it made.
func (store *Store) FailWrites(failWrite func(key string) error) {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	store.fail = failWrite
}

var registry struct {
	sync.Mutex
	stores map[string]*Store
	next   int
}

var registerOnce = sync.OnceFunc(func() {
	storage.Register("crash", func(_ context.Context, location *url.URL) (storage.Bucket, error) {
		registry.Lock()
		store := registry.stores[location.Host]
		registry.Unlock()
		if store == nil {
			return nil, fmt.Errorf("crashfs: no store %q", location.Host)
		}
		return &bucket{backingStore: store, prefix: strings.Trim(location.Path, "/")}, nil
	})
})

// New returns an empty store, registered under a fresh crash:// host name.
func New() *Store {
	registerOnce()
	registry.Lock()
	defer registry.Unlock()
	if registry.stores == nil {
		registry.stores = map[string]*Store{}
	}
	registry.next++
	store := &Store{host: "s" + strconv.Itoa(registry.next), objects: map[string]object{}}
	registry.stores[store.host] = store
	return store
}

// URL returns the URL of a location inside the store, such as
// crash://s3/lake.
func (store *Store) URL(path string) string {
	if path == "" {
		return "crash://" + store.host
	}
	return "crash://" + store.host + "/" + strings.Trim(path, "/")
}

// Forget takes the store's URLs away, so that its memory can be freed. A
// store that is never forgotten lives as long as the process, which a test
// that makes hundreds of images notices.
func (store *Store) Forget() {
	registry.Lock()
	defer registry.Unlock()
	if registry.stores[store.host] == store {
		delete(registry.stores, store.host)
	}
}

// InPlaceOf puts the store behind the URLs of another one, and returns a
// function that puts the other one back. A machine that starts again finds
// its disk at the URLs it had, and an image has URLs of its own. A URL can
// be part of what a program remembers: the engine takes a source whose URL
// changed for another source.
//
// One store at a time can be in place of another.
func (store *Store) InPlaceOf(other *Store) (putBack func()) {
	registry.Lock()
	defer registry.Unlock()
	if registry.stores[other.host] != other {
		panic("crashfs: " + other.host + " already has another store in its place")
	}
	own := store.host
	store.host = other.host
	registry.stores[other.host] = store
	return func() {
		registry.Lock()
		defer registry.Unlock()
		store.host = own
		registry.stores[other.host] = other
	}
}

// Ops returns the journal so far.
func (store *Store) Ops() []Op {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	return append([]Op(nil), store.ops...)
}

// Len returns the number of recorded writes.
func (store *Store) Len() int {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	return len(store.ops)
}

// Mark returns the current journal length, to bound a later Trace or Image
// to the writes of one epoch.
func (store *Store) Mark() int { return store.Len() }

// Trace returns the journal entries from..to, one per line.
func (store *Store) Trace(from, until int) string {
	var trace strings.Builder
	for _, operation := range store.Ops() {
		if operation.Seq > from && operation.Seq <= until {
			trace.WriteString(operation.String())
			trace.WriteByte('\n')
		}
	}
	return trace.String()
}

// object is one stored object: its bytes and when they were written.
type object struct {
	data    []byte
	modTime time.Time
}

// Objects returns a copy of what the store holds.
func (store *Store) Objects() map[string][]byte {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	out := make(map[string][]byte, len(store.objects))
	for objectKey, stored := range store.objects {
		out[objectKey] = stored.data
	}
	return out
}

// Age moves the write time of every object whose key starts with prefix
// back by the given time, so that a test can reach code that only acts on
// objects older than a retention period, or place a file in the past for
// a source that orders its input by modification time. The journal moves
// with the store, so an image of it has the same times.
func (store *Store) Age(prefix string, back time.Duration) {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	for objectKey, stored := range store.objects {
		if strings.HasPrefix(objectKey, prefix) {
			stored.modTime = stored.modTime.Add(-back)
			store.objects[objectKey] = stored
		}
	}
	for i, operation := range store.ops {
		if strings.HasPrefix(operation.Key, prefix) {
			store.ops[i].ModTime = operation.ModTime.Add(-back)
		}
	}
}

// kept reports, for a journal of n ops, which of them a crash under m
// leaves behind, and which are left half written.
func kept(ops []Op, writeCount int, model Model, tear bool) (keep []bool, torn []bool) {
	keep = make([]bool, writeCount)
	torn = make([]bool, writeCount)
	for i := range writeCount {
		keep[i] = true
	}
	if model == Kill {
		return keep, torn
	}
	// An ordered write makes every earlier write of the run durable. Walk
	// back from the end: everything before the last ordered write stays.
	covered := -1
	for i := writeCount - 1; i >= 0; i-- {
		if ops[i].Mode == storage.WriteOrdered || ops[i].Mode == storage.WriteDurable {
			covered = i
			break
		}
	}
	for i := range writeCount {
		switch ops[i].Mode {
		case storage.WriteBestEffort:
			keep[i], torn[i] = tear, tear
		case storage.WriteDeferred:
			if i > covered {
				keep[i], torn[i] = tear, tear
			}
		}
	}
	return keep, torn
}

// Image returns a new store holding what a crash after the first n writes
// of s would have left, under model m. With tear, writes the model allows
// to be lost are instead left with half their bytes, which is the other
// outcome the contract allows.
func (store *Store) Image(writeCount int, model Model, tear bool) *Store {
	ops := store.Ops()
	writeCount = min(writeCount, len(ops))
	keep, torn := kept(ops, writeCount, model, tear)
	out := New()
	out.off = true
	for i := range writeCount {
		operation := ops[i]
		if !keep[i] {
			if operation.Kind == OpDelete {
				delete(out.objects, operation.Key) // a delete is not a write to lose
			}
			continue
		}
		data := operation.Data
		if torn[i] {
			data = data[:len(data)/2]
		}
		switch operation.Kind {
		case OpDelete:
			delete(out.objects, operation.Key)
		default:
			// A kept write replaces what is there: PutIfAbsent only
			// recorded ops that stored something. It keeps the time it
			// was written at, as a crash leaves it.
			out.objects[operation.Key] = object{data: data, modTime: operation.ModTime}
		}
	}
	out.off = false
	return out
}

// bucket is a view of a store under a key prefix.
type bucket struct {
	backingStore *Store
	prefix       string
}

func (view *bucket) key(key string) (string, error) {
	if err := storage.ValidateKey(key); err != nil {
		return "", err
	}
	if view.prefix == "" {
		return key, nil
	}
	return view.prefix + "/" + key, nil
}

// JoinsSyncGroups reports that these writes are ordered, as a local
// bucket's are.
func (view *bucket) JoinsSyncGroups() bool { return true }

func (view *bucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(storage.ObjectInfo{}, err)
			return
		}
		full := prefix
		if view.prefix != "" {
			full = view.prefix + "/" + prefix
		}
		view.backingStore.mutex.Lock()
		var keys []string
		for objectKey := range view.backingStore.objects {
			if strings.HasPrefix(objectKey, full) {
				keys = append(keys, objectKey)
			}
		}
		infos := make(map[string]storage.ObjectInfo, len(keys))
		for _, key := range keys {
			stored := view.backingStore.objects[key]
			infos[key] = storage.ObjectInfo{Size: int64(len(stored.data)), ModTime: stored.modTime,
				ETag: strconv.FormatInt(int64(len(stored.data)), 16)}
		}
		view.backingStore.mutex.Unlock()
		sortStrings(keys)
		for _, key := range keys {
			rel := strings.TrimPrefix(key, view.prefix)
			rel = strings.TrimPrefix(rel, "/")
			info := infos[key]
			info.Key = rel
			if !yield(info, nil) {
				return
			}
		}
	}
}

func sortStrings(texts []string) {
	for i := 1; i < len(texts); i++ {
		for j := i; j > 0 && texts[j] < texts[j-1]; j-- {
			texts[j], texts[j-1] = texts[j-1], texts[j]
		}
	}
}

func (view *bucket) get(ctx context.Context, key string) ([]byte, error) {
	fullKey, err := view.key(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	view.backingStore.mutex.Lock()
	stored, ok := view.backingStore.objects[fullKey]
	view.backingStore.mutex.Unlock()
	if !ok {
		return nil, fmt.Errorf("crashfs %q: %w", key, storage.ErrNotExist)
	}
	return stored.data, nil
}

func (view *bucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	data, err := view.get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

var _ storage.RangeOpener = (*bucket)(nil)

// OpenRange implements storage.RangeOpener, so that a source reading a
// large file in byte ranges is tested through the same path under crashfs
// as it takes in a real backend, and not through the read-from-the-start
// fallback.
func (view *bucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := storage.ValidateRange(offset, length); err != nil {
		return nil, err
	}
	data, err := view.get(ctx, key)
	if err != nil {
		return nil, err
	}
	if offset >= int64(len(data)) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := min(offset+length, int64(len(data)))
	if offset+length < offset { // a length that runs past the end of int64 means "the rest"
		end = int64(len(data))
	}
	return io.NopCloser(bytes.NewReader(data[offset:end])), nil
}

func (view *bucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	fullKey, err := view.key(key)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return storage.ObjectInfo{}, err
	}
	view.backingStore.mutex.Lock()
	stored, ok := view.backingStore.objects[fullKey]
	view.backingStore.mutex.Unlock()
	if !ok {
		return storage.ObjectInfo{}, fmt.Errorf("crashfs %q: %w", key, storage.ErrNotExist)
	}
	return storage.ObjectInfo{Key: key, Size: int64(len(stored.data)), ModTime: stored.modTime,
		ETag: strconv.FormatInt(int64(len(stored.data)), 16)}, nil
}

func (view *bucket) store(ctx context.Context, key string, reader io.Reader, ifAbsent bool) error {
	fullKey, err := view.key(key)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return fmt.Errorf("crashfs put %q: %w", key, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	kind := OpPut
	if ifAbsent {
		kind = OpPutIfAbsent
	}
	view.backingStore.mutex.Lock()
	defer view.backingStore.mutex.Unlock()
	if view.backingStore.fail != nil {
		if err := view.backingStore.fail(fullKey); err != nil {
			return err
		}
	}
	if ifAbsent {
		if _, ok := view.backingStore.objects[fullKey]; ok {
			return fmt.Errorf("crashfs %q: %w", key, storage.ErrExists)
		}
	}
	written := time.Now()
	view.backingStore.objects[fullKey] = object{data: data, modTime: written}
	if !view.backingStore.off {
		view.backingStore.ops = append(view.backingStore.ops, Op{Seq: len(view.backingStore.ops) + 1, Kind: kind, Key: fullKey,
			Mode: storage.WriteMode(ctx), Data: data, ModTime: written})
	}
	return nil
}

func (view *bucket) Put(ctx context.Context, key string, reader io.Reader) error {
	return view.store(ctx, key, reader, false)
}

func (view *bucket) PutIfAbsent(ctx context.Context, key string, reader io.Reader) error {
	return view.store(ctx, key, reader, true)
}

func (view *bucket) Delete(ctx context.Context, key string) error {
	fullKey, err := view.key(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	view.backingStore.mutex.Lock()
	defer view.backingStore.mutex.Unlock()
	if _, ok := view.backingStore.objects[fullKey]; !ok {
		return nil
	}
	delete(view.backingStore.objects, fullKey)
	if !view.backingStore.off {
		view.backingStore.ops = append(view.backingStore.ops, Op{Seq: len(view.backingStore.ops) + 1, Kind: OpDelete, Key: fullKey, Mode: storage.WriteMode(ctx)})
	}
	return nil
}
