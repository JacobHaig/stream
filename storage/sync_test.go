package storage_test

import (
	"context"
	"io"
	"iter"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/storagetest"
)

// grouped is a Bucket whose writes go through a sync group.
type grouped struct {
	storage.Bucket
	g        *storage.SyncGroup
	deferred bool
}

func (b grouped) ctx(ctx context.Context) context.Context {
	if b.deferred {
		return b.g.Deferred(ctx)
	}
	return b.g.Ordered(ctx)
}

func (b grouped) Put(ctx context.Context, key string, r io.Reader) error {
	return b.Bucket.Put(b.ctx(ctx), key, r)
}

func (b grouped) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	return b.Bucket.PutIfAbsent(b.ctx(ctx), key, r)
}

func (b grouped) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return b.Bucket.List(ctx, prefix)
}

// TestLocalSyncGroupContract runs the contract with every write in a sync
// group, ordered and deferred: groups change durability, nothing else.
func TestLocalSyncGroupContract(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		name := "ordered"
		if deferred {
			name = "deferred"
		}
		t.Run(name, func(t *testing.T) {
			storagetest.Run(t, func(t *testing.T) storage.Bucket {
				b, err := storage.NewLocal(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				return grouped{Bucket: b, g: storage.NewSyncGroup(), deferred: deferred}
			}, storagetest.Rejects(storage.ValidateLocalKey))
		})
	}
}

func TestJoinsSyncGroups(t *testing.T) {
	l, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sub, err := storage.Sub(l, "a/b")
	if err != nil {
		t.Fatal(err)
	}
	memSub, err := storage.Sub(storage.NewMem(), "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		b    storage.Bucket
		want bool
	}{{"local", l, true}, {"sub of local", sub, true}, {"mem", storage.NewMem(), false}, {"sub of mem", memSub, false}} {
		if got := storage.JoinsSyncGroups(c.b); got != c.want {
			t.Errorf("JoinsSyncGroups(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestSyncGroupCalls checks which sync calls each kind of write makes.
// The counts are process-wide, so this test does not run in parallel.
func TestSyncGroupCalls(t *testing.T) {
	ctx := context.Background()
	b, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Make the directory first, so that the counts below do not include it.
	if err := b.Put(ctx, "d/first", strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	put := func(ctx context.Context, key string) storage.SyncStats {
		t.Helper()
		before := storage.LocalSyncStats()
		if err := b.Put(ctx, key, strings.NewReader("data")); err != nil {
			t.Fatal(err)
		}
		return storage.LocalSyncStats().Sub(before)
	}
	darwin := runtime.GOOS == "darwin"
	const perPut = 2 // a durable put syncs the file and its directory

	// Outside a group: the file and its directory are synced in full.
	if got := put(ctx, "d/durable"); got.Writes != 1 || got.FullSyncs != perPut || got.Barriers != 0 {
		t.Errorf("durable put: %+v, want 1 write, %d full syncs, no barrier", got, perPut)
	}

	g := storage.NewSyncGroup()
	ordered := put(g.Ordered(ctx), "d/ordered")
	deferred := put(g.Deferred(ctx), "d/deferred")
	before := storage.LocalSyncStats()
	if err := g.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	flush := storage.LocalSyncStats().Sub(before)
	if err := g.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	again := storage.LocalSyncStats().Sub(before).Sub(flush)
	if darwin {
		if ordered.FullSyncs != 0 || ordered.Barriers != 1 || ordered.PlainSyncs != 2 {
			t.Errorf("ordered put: %+v, want 2 plain syncs and 1 barrier", ordered)
		}
		if deferred.FullSyncs != 0 || deferred.Barriers != 0 || deferred.PlainSyncs != 2 {
			t.Errorf("deferred put: %+v, want 2 plain syncs", deferred)
		}
		if flush.FullSyncs != 1 {
			t.Errorf("flush: %+v, want 1 full sync", flush)
		}
	} else {
		// fsync is the durability point: group writes sync as durable ones.
		if ordered.FullSyncs != perPut || deferred.FullSyncs != perPut || flush.FullSyncs != 0 {
			t.Errorf("ordered %+v, deferred %+v, flush %+v: want %d, %d and 0 full syncs", ordered, deferred, flush, perPut, perPut)
		}
	}
	if again != (storage.SyncStats{}) {
		t.Errorf("second flush of a clean group: %+v, want no calls", again)
	}

	// Defer turns a group's ordered context into a deferred one, and leaves
	// a context without a group alone.
	if got := put(storage.Defer(g.Ordered(ctx)), "d/defer"); darwin && got.Barriers != 0 {
		t.Errorf("Defer(ordered) put: %+v, want no barrier", got)
	}
	if got := put(storage.Defer(ctx), "d/plain"); got.FullSyncs != perPut {
		t.Errorf("Defer(no group) put: %+v, want %d full syncs", got, perPut)
	}
	if err := g.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// A best-effort write is never synced, in a group or not, and Defer
	// leaves it best effort.
	for name, ctx := range map[string]context.Context{
		"no group": storage.BestEffort(ctx), "ordered": storage.BestEffort(g.Ordered(ctx)),
		"deferred": storage.Defer(storage.BestEffort(g.Ordered(ctx))),
	} {
		got := put(ctx, "d/hint")
		if got.Writes != 1 || got.FullSyncs != 0 || got.Barriers != 0 || got.PlainSyncs != 0 {
			t.Errorf("best-effort put (%s): %+v, want 1 write and no sync", name, got)
		}
	}
	// A directory it creates is still synced, so that durable writes
	// into the directory later do not depend on the best-effort one.
	if got := put(storage.BestEffort(ctx), "new/hint"); got.FullSyncs+got.PlainSyncs == 0 {
		t.Errorf("best-effort put into a new directory: %+v, want the directory synced", got)
	}
	rc, err := b.Open(ctx, "d/hint")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || string(data) != "data" {
		t.Errorf("best-effort put: read %q, %v", data, err)
	}
}

// TestSyncGroupSharedBarrier checks that concurrent ordered writes share
// barriers instead of issuing one each, and that they all land.
func TestSyncGroupSharedBarrier(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("barriers are used on macOS only")
	}
	ctx := context.Background()
	b, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	g := storage.NewSyncGroup()
	const n = 32
	before := storage.LocalSyncStats()
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			if err := b.Put(g.Ordered(ctx), "k/"+string(rune('a'+i)), strings.NewReader("v")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	got := storage.LocalSyncStats().Sub(before)
	if got.Writes != n || got.Barriers < 1 || got.Barriers > n {
		t.Errorf("%d concurrent ordered puts: %+v", n, got)
	}
	t.Logf("%d concurrent ordered puts: %d barriers", n, got.Barriers)
	if err := g.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if _, err := b.Stat(ctx, "k/"+string(rune('a'+i))); err != nil {
			t.Error(err)
		}
	}
}
