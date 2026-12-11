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

func (k Kind) String() string {
	switch k {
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
}

// String describes an op in one line, for a trace of an epoch.
func (o Op) String() string {
	return fmt.Sprintf("%3d %-13s %-11s %s (%d bytes)", o.Seq, o.Kind, o.Mode, o.Key, len(o.Data))
}

// Model is how a crash image loses writes.
type Model int

const (
	// Kill keeps every write that returned.
	Kill Model = iota
	// PowerLoss keeps only the writes the storage contract guarantees.
	PowerLoss
)

func (m Model) String() string {
	if m == Kill {
		return "kill"
	}
	return "power-loss"
}

// Store is an in-memory object store that records what is written to it.
type Store struct {
	id string

	mu      sync.Mutex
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
func (s *Store) FailWrites(f func(key string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = f
}

var registry struct {
	sync.Mutex
	m    map[string]*Store
	next int
}

var registerOnce = sync.OnceFunc(func() {
	storage.Register("crash", func(_ context.Context, u *url.URL) (storage.Bucket, error) {
		registry.Lock()
		s := registry.m[u.Host]
		registry.Unlock()
		if s == nil {
			return nil, fmt.Errorf("crashfs: no store %q", u.Host)
		}
		return &bucket{s: s, prefix: strings.Trim(u.Path, "/")}, nil
	})
})

// New returns an empty store, registered under a fresh crash:// host name.
func New() *Store {
	registerOnce()
	registry.Lock()
	defer registry.Unlock()
	if registry.m == nil {
		registry.m = map[string]*Store{}
	}
	registry.next++
	s := &Store{id: "s" + strconv.Itoa(registry.next), objects: map[string]object{}}
	registry.m[s.id] = s
	return s
}

// URL returns the URL of a location inside the store, such as
// crash://s3/lake.
func (s *Store) URL(path string) string {
	if path == "" {
		return "crash://" + s.id
	}
	return "crash://" + s.id + "/" + strings.Trim(path, "/")
}

// Ops returns the journal so far.
func (s *Store) Ops() []Op {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Op(nil), s.ops...)
}

// Len returns the number of recorded writes.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ops)
}

// Mark returns the current journal length, to bound a later Trace or Image
// to the writes of one epoch.
func (s *Store) Mark() int { return s.Len() }

// Trace returns the journal entries from..to, one per line.
func (s *Store) Trace(from, to int) string {
	var b strings.Builder
	for _, o := range s.Ops() {
		if o.Seq > from && o.Seq <= to {
			b.WriteString(o.String())
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// object is one stored object: its bytes and when they were written.
type object struct {
	data    []byte
	modTime time.Time
}

// Objects returns a copy of what the store holds.
func (s *Store) Objects() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string][]byte, len(s.objects))
	for key, stored := range s.objects {
		out[key] = stored.data
	}
	return out
}

// Age moves the write time of every object whose key starts with prefix
// back by the given time, so that a test can reach code that only acts on
// objects older than a retention period.
func (s *Store) Age(prefix string, by time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, stored := range s.objects {
		if strings.HasPrefix(key, prefix) {
			stored.modTime = stored.modTime.Add(-by)
			s.objects[key] = stored
		}
	}
}

// kept reports, for a journal of n ops, which of them a crash under m
// leaves behind, and which are left half written.
func kept(ops []Op, n int, m Model, tear bool) (keep []bool, torn []bool) {
	keep = make([]bool, n)
	torn = make([]bool, n)
	for i := range n {
		keep[i] = true
	}
	if m == Kill {
		return keep, torn
	}
	// An ordered write makes every earlier write of the run durable. Walk
	// back from the end: everything before the last ordered write stays.
	covered := -1
	for i := n - 1; i >= 0; i-- {
		if ops[i].Mode == storage.WriteOrdered || ops[i].Mode == storage.WriteDurable {
			covered = i
			break
		}
	}
	for i := range n {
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
func (s *Store) Image(n int, m Model, tear bool) *Store {
	ops := s.Ops()
	n = min(n, len(ops))
	keep, torn := kept(ops, n, m, tear)
	out := New()
	out.off = true
	b := &bucket{s: out}
	ctx := context.Background()
	for i := range n {
		o := ops[i]
		if !keep[i] {
			if o.Kind == OpDelete {
				_ = b.Delete(ctx, o.Key) // a delete is not a write to lose
			}
			continue
		}
		data := o.Data
		if torn[i] {
			data = data[:len(data)/2]
		}
		switch o.Kind {
		case OpDelete:
			_ = b.Delete(ctx, o.Key)
		default:
			// A kept write replaces what is there: PutIfAbsent only
			// recorded ops that stored something.
			_ = b.Put(ctx, o.Key, bytes.NewReader(data))
		}
	}
	out.off = false
	return out
}

// bucket is a view of a store under a key prefix.
type bucket struct {
	s      *Store
	prefix string
}

func (b *bucket) key(key string) (string, error) {
	if err := storage.ValidateKey(key); err != nil {
		return "", err
	}
	if b.prefix == "" {
		return key, nil
	}
	return b.prefix + "/" + key, nil
}

// JoinsSyncGroups reports that these writes are ordered, as a local
// bucket's are.
func (b *bucket) JoinsSyncGroups() bool { return true }

func (b *bucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(storage.ObjectInfo{}, err)
			return
		}
		full := prefix
		if b.prefix != "" {
			full = b.prefix + "/" + prefix
		}
		b.s.mu.Lock()
		var keys []string
		for k := range b.s.objects {
			if strings.HasPrefix(k, full) {
				keys = append(keys, k)
			}
		}
		infos := make(map[string]storage.ObjectInfo, len(keys))
		for _, key := range keys {
			stored := b.s.objects[key]
			infos[key] = storage.ObjectInfo{Size: int64(len(stored.data)), ModTime: stored.modTime,
				ETag: strconv.FormatInt(int64(len(stored.data)), 16)}
		}
		b.s.mu.Unlock()
		sortStrings(keys)
		for _, k := range keys {
			rel := strings.TrimPrefix(k, b.prefix)
			rel = strings.TrimPrefix(rel, "/")
			info := infos[k]
			info.Key = rel
			if !yield(info, nil) {
				return
			}
		}
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func (b *bucket) get(ctx context.Context, key string) ([]byte, error) {
	k, err := b.key(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.s.mu.Lock()
	stored, ok := b.s.objects[k]
	b.s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("crashfs %q: %w", key, storage.ErrNotExist)
	}
	return stored.data, nil
}

func (b *bucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	data, err := b.get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (b *bucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	k, err := b.key(key)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return storage.ObjectInfo{}, err
	}
	b.s.mu.Lock()
	stored, ok := b.s.objects[k]
	b.s.mu.Unlock()
	if !ok {
		return storage.ObjectInfo{}, fmt.Errorf("crashfs %q: %w", key, storage.ErrNotExist)
	}
	return storage.ObjectInfo{Key: key, Size: int64(len(stored.data)), ModTime: stored.modTime,
		ETag: strconv.FormatInt(int64(len(stored.data)), 16)}, nil
}

func (b *bucket) store(ctx context.Context, key string, r io.Reader, ifAbsent bool) error {
	k, err := b.key(key)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(r)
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
	b.s.mu.Lock()
	defer b.s.mu.Unlock()
	if b.s.fail != nil {
		if err := b.s.fail(k); err != nil {
			return err
		}
	}
	if ifAbsent {
		if _, ok := b.s.objects[k]; ok {
			return fmt.Errorf("crashfs %q: %w", key, storage.ErrExists)
		}
	}
	b.s.objects[k] = object{data: data, modTime: time.Now()}
	if !b.s.off {
		b.s.ops = append(b.s.ops, Op{Seq: len(b.s.ops) + 1, Kind: kind, Key: k,
			Mode: storage.WriteMode(ctx), Data: data})
	}
	return nil
}

func (b *bucket) Put(ctx context.Context, key string, r io.Reader) error {
	return b.store(ctx, key, r, false)
}

func (b *bucket) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	return b.store(ctx, key, r, true)
}

func (b *bucket) Delete(ctx context.Context, key string) error {
	k, err := b.key(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.s.mu.Lock()
	defer b.s.mu.Unlock()
	if _, ok := b.s.objects[k]; !ok {
		return nil
	}
	delete(b.s.objects, k)
	if !b.s.off {
		b.s.ops = append(b.s.ops, Op{Seq: len(b.s.ops) + 1, Kind: OpDelete, Key: k, Mode: storage.WriteMode(ctx)})
	}
	return nil
}
