package files

import (
	"context"
	"fmt"
	"hash/fnv"
	"iter"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// rangeBucket is a timedBucket that also offers the two capabilities a
// seal needs: a listing that starts after a key, and a token for the keys
// at or below one.
//
// The token is a hash of the keys in the range, so it is right by
// construction: it moves when a key is added or removed there and not
// otherwise, which is exactly what storage.RangeRevisioner promises. A
// token the test could hold still by hand would prove nothing, because
// then the test, not the source, would be deciding what is safe to skip.
type rangeBucket struct {
	*timedBucket
	mutex sync.Mutex
	// from records the boundary of every listing, so a test can see what
	// the source skipped rather than infer it from a timing.
	from []string
	// deaf, when set, is the answer every RevisionBelow gives (see deafen).
	deaf string
	// during, when set, runs once, when a listing is about to give a key
	// at or above duringKey.
	during    func()
	duringKey string
}

func newRangeBucket() *rangeBucket { return &rangeBucket{timedBucket: newTimedBucket()} }

func (bucket *rangeBucket) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	bucket.mutex.Lock()
	bucket.from = append(bucket.from, after)
	bucket.mutex.Unlock()
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range bucket.timedBucket.ListFrom(ctx, prefix, after) {
			bucket.mutex.Lock()
			during := bucket.during
			if during != nil && info.Key >= bucket.duringKey {
				bucket.during = nil
			} else {
				during = nil
			}
			bucket.mutex.Unlock()
			if during != nil {
				during()
			}
			if !yield(info, err) {
				return
			}
		}
	}
}

// deafen makes the bucket answer every later RevisionBelow with what it
// answers now, however the keys change. It stands for the one thing a
// token cannot be made to promise: a file system, usually a network
// share, that is slow to show that a directory gained an entry.
func (bucket *rangeBucket) deafen(ctx context.Context, through string) {
	token, err := bucket.RevisionBelow(ctx, through, "")
	if err != nil {
		panic(err)
	}
	bucket.mutex.Lock()
	bucket.deaf = token
	bucket.mutex.Unlock()
}

func (bucket *rangeBucket) RevisionBelow(ctx context.Context, through, prev string) (string, error) {
	if through == "" {
		return "", nil
	}
	bucket.mutex.Lock()
	deaf := bucket.deaf
	bucket.mutex.Unlock()
	if deaf != "" {
		return deaf, nil
	}
	hash := fnv.New64a()
	for info, err := range bucket.timedBucket.List(ctx, "") {
		if err != nil {
			return "", err
		}
		if info.Key <= through {
			fmt.Fprintf(hash, "%s\x00", info.Key)
		}
	}
	return strconv.FormatUint(hash.Sum64(), 16), nil
}

// boundaries returns the boundary of every listing since the last call.
func (bucket *rangeBucket) boundaries() []string {
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()
	out := bucket.from
	bucket.from = nil
	return out
}

// sealed drives a partitioned folder until the source has a seal it can
// use, and returns the offset it has reached and the boundary it sealed.
//
// A boundary costs two listings to establish: one to find it, and one
// taken against a token from before that listing, which is what keeps a
// file that arrives mid-listing from being skipped for ever. The folders
// are named so that a test can add one below the boundary later.
func sealed(t *testing.T, bucket *rangeBucket, src typed.Source[entry]) (typed.Offset, string) {
	t.Helper()
	old := time.Now().Add(-24 * time.Hour)
	var offset typed.Offset
	// One file an epoch, two folders, so that the first folder ends with
	// every file in it read and the second is the one still being filled.
	for index, key := range []string{"day=01/a.jsonl", "day=01/b.jsonl", "day=02/a.jsonl", "day=02/b.jsonl"} {
		bucket.write(t, key, int64(index+1), old.Add(time.Duration(index)*time.Minute))
		next := mustLatest(t, src, offset)
		if got := mustRead(t, src, offset, next); len(got) != 1 {
			t.Fatalf("epoch %d read %v, want one row", index+1, got)
		}
		offset = next
	}
	// Two more checks with nothing new: the first takes a token for the
	// boundary, the second is the one that may use it.
	for range 2 {
		if next := mustLatest(t, src, offset); string(next) != string(offset) {
			t.Fatalf("a check with nothing new moved the offset")
		}
	}
	bucket.boundaries()
	if next := mustLatest(t, src, offset); string(next) != string(offset) {
		t.Fatalf("a check with nothing new moved the offset")
	}
	from := bucket.boundaries()
	if len(from) != 1 || from[0] == "" {
		t.Fatalf("the listing started from %q, want a boundary: the folder was never sealed", from)
	}
	return offset, from[0]
}

// TestSealSkipsAFinishedFolder is the win: once a folder is finished with,
// a check does not list it again.
func TestSealSkipsAFinishedFolder(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	_, boundary := sealed(t, bucket, src)
	if boundary != "day=01/b.jsonl" {
		t.Errorf("sealed at %q, want the end of the finished folder", boundary)
	}
}

// TestSealIsNotTheActiveFolder: the boundary must stay below the folder a
// writer is still filling, or every arrival would move the token and
// nothing would ever be skipped.
func TestSealIsNotTheActiveFolder(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	_, boundary := sealed(t, bucket, src)
	if boundary >= "day=02/" {
		t.Errorf("sealed at %q, which is inside or above the folder still being written", boundary)
	}
}

// The files a late arrival can be, each with a key below the boundary so
// that a listing which started after it would never see the file.
var lateArrivals = []struct {
	name string
	key  string
	age  time.Duration
}{
	// Beside files already read, in a folder that is finished with.
	{name: "in a sealed folder", key: "day=01/aa.jsonl"},
	// In a folder that did not exist when the boundary was drawn: no
	// per-folder check covers it, so only a check over the whole range
	// can catch it.
	{name: "in a folder that is new", key: "day=00/a.jsonl"},
	// The same two, written by a tool that keeps the old timestamp (cp -p,
	// rsync -t, tar), so that they land below the watermark as well.
	{name: "back-dated in a sealed folder", key: "day=01/ab.jsonl", age: 48 * time.Hour},
	{name: "back-dated in a folder that is new", key: "day=00/b.jsonl", age: 48 * time.Hour},
}

// TestALateFileUnderTheSealIsNeverLost is the safety property. A file with
// a key that sorts below the boundary is exactly what a listing that starts
// after the boundary cannot see. The source must read it once, and say so
// in its backlog until it has. A source with no read set cannot place a
// file below the watermark, and must fail instead of passing it over.
func TestALateFileUnderTheSealIsNeverLost(t *testing.T) {
	for _, arrival := range lateArrivals {
		for _, keepsReadSet := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/read set %t", arrival.name, keepsReadSet), func(t *testing.T) {
				bucket := newRangeBucket()
				src := sourceOver(bucket)
				if keepsReadSet {
					withReadSet(t, src)
				}
				offset, boundary := sealed(t, bucket, src)
				if arrival.key >= boundary {
					t.Fatalf("key %q is not below the boundary %q: the test proves nothing", arrival.key, boundary)
				}
				bucket.write(t, arrival.key, 99, time.Now().Add(-arrival.age))
				waiting, backlogErr := backlogOf(t, src, offset)
				next, err := src.Latest(t.Context(), offset)
				if arrival.age > 0 && !keepsReadSet {
					if err == nil || backlogErr == nil {
						t.Fatalf("a file below the watermark at %q was taken quietly: backlog %v, epoch %v", arrival.key, backlogErr, err)
					}
					return
				}
				if err != nil || backlogErr != nil {
					t.Fatalf("a file at %q should be read, not refused: backlog %v, epoch %v", arrival.key, backlogErr, err)
				}
				if waiting != 1 {
					t.Errorf("the backlog counts %d files, want the late one", waiting)
				}
				if got := mustRead(t, src, offset, next); len(got) != 1 || got[0] != 99 {
					t.Fatalf("the epoch read %v, want the late file", got)
				}
				// Once, and once only, however the seal is built again.
				for range 4 {
					again := mustLatest(t, src, next)
					if got := mustRead(t, src, next, again); len(got) != 0 {
						t.Fatalf("a later epoch read %v again", got)
					}
					next = again
				}
				if got := mustRead(t, src, nil, next); len(got) != 5 {
					t.Fatalf("a replay of the history read %v, want each of the five files once", got)
				}
			})
		}
	}
}

// backlogOf counts the files waiting past an offset.
func backlogOf(t *testing.T, src typed.Source[entry], offset typed.Offset) (int, error) {
	t.Helper()
	waiting, _, _, err := src.(interface {
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	}).Backlog(t.Context(), offset)
	return waiting, err
}

// TestSealIsDroppedWhenTheOffsetIsNotTheOneItWasMadeFor covers a crash: a
// run that is replayed asks for an epoch from an older offset, and a seal
// made against a later one says nothing about what that offset had read.
func TestSealIsDroppedWhenTheOffsetIsNotTheOneItWasMadeFor(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	offset, _ := sealed(t, bucket, src)

	// A fresh file, so that the next check has something to do.
	bucket.write(t, "day=02/c.jsonl", 50, time.Now())
	bucket.boundaries()
	if _, err := src.Latest(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, from := range bucket.boundaries() {
		if from != "" {
			t.Errorf("a check from the empty offset started at %q, want the whole folder", from)
		}
	}
	// And the history still replays whole, which is the path a recompute
	// takes: the seal must not touch it.
	whole := mustLatest(t, src, offset)
	rows := mustRead(t, src, nil, whole)
	if len(rows) != 5 {
		t.Fatalf("a replay of the whole history read %d rows, want 5", len(rows))
	}
}

// TestSealSurvivesARestart: the seal is a cache, so a new source over the
// same folder and the same offset reads the same epoch. Nothing about
// exactly-once may depend on what one process happens to remember.
func TestSealSurvivesARestart(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	offset, _ := sealed(t, bucket, src)
	bucket.write(t, "day=02/c.jsonl", 50, time.Now())

	fresh := sourceOver(bucket)
	next, err := fresh.Latest(t.Context(), offset)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustRead(t, fresh, offset, next); len(got) != 1 || got[0] != 50 {
		t.Fatalf("a new source read %v, want the one new file", got)
	}
	// The same epoch from the source that holds the seal, which is what
	// the engine would replay after a crash.
	if got := mustRead(t, src, offset, next); len(got) != 1 || got[0] != 50 {
		t.Fatalf("the epoch replayed as %v, want the one new file", got)
	}
}

// TestSealKeepsTheSummaryOfWhatItSkips: the offset's count and digest of
// the files below the watermark must come out the same whether or not the
// listing skipped part of the folder, or a later check would call the
// summary wrong and fail a sound pipeline.
func TestSealKeepsTheSummaryOfWhatItSkips(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	offset, _ := sealed(t, bucket, src)
	sealedState := readOffset(t, offset)

	// The same folder, the same epochs, read by a source that never
	// sealed anything because the bucket offers no ranged check.
	plain := newTimedBucket()
	plainSrc := sourceOver(plain)
	old := time.Now().Add(-24 * time.Hour)
	var plainAt typed.Offset
	for index, key := range []string{"day=01/a.jsonl", "day=01/b.jsonl", "day=02/a.jsonl", "day=02/b.jsonl"} {
		plain.write(t, key, int64(index+1), old.Add(time.Duration(index)*time.Minute))
		plainAt = mustLatest(t, plainSrc, plainAt)
	}
	plainState := readOffset(t, plainAt)
	if sealedState.Below != plainState.Below {
		t.Errorf("below the watermark: sealed %+v, unsealed %+v", sealedState.Below, plainState.Below)
	}
	// The two runs stamped their files from their own clocks, so only
	// the key of the watermark is comparable; the summary above is the
	// part that a later check measures a listing against.
	if sealedState.Through.Key != plainState.Through.Key {
		t.Errorf("watermark: sealed at %q, unsealed at %q", sealedState.Through.Key, plainState.Through.Key)
	}
	if sealedState.Read != plainState.Read {
		t.Errorf("files read: sealed %d, unsealed %d", sealedState.Read, plainState.Read)
	}
}

// sealClock puts the source's seal expiry on a clock the test moves, so
// that half a minute passes without the test waiting for it.
func sealClock(t *testing.T, src typed.Source[entry]) *time.Time {
	t.Helper()
	concrete, ok := src.(*source[entry])
	if !ok {
		t.Fatalf("the source is a %T, which keeps no seal", src)
	}
	offset := time.Now()
	concrete.seals.clock = func() time.Time { return offset }
	return &offset
}

// listedFrom is the boundary of the one listing the last check made.
func listedFrom(t *testing.T, bucket *rangeBucket) string {
	t.Helper()
	from := bucket.boundaries()
	if len(from) != 1 {
		t.Fatalf("the check made %d listings, want one", len(from))
	}
	return from[0]
}

// TestSealIsDroppedNowAndThen. A seal rests on the file system moving a
// directory's time when an entry is added to it. The idle cache already
// lists now and then rather than trust that for ever, and a seal must not
// be the thing that makes that bound unlimited.
func TestSealIsDroppedNowAndThen(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	clock := sealClock(t, src)
	offset, boundary := sealed(t, bucket, src)

	mustLatest(t, src, offset)
	if got := listedFrom(t, bucket); got != boundary {
		t.Fatalf("listed from %q, want the seal at %q still in force", got, boundary)
	}
	*clock = clock.Add(sealFor)
	mustLatest(t, src, offset)
	if got := listedFrom(t, bucket); got != "" {
		t.Errorf("listed from %q after %s, want the whole folder", got, sealFor)
	}
}

// TestADeafFileSystemCostsTheSealAndNotTheFile is why the expiry is
// there. The bucket is made to answer with a token that never moves, so
// the source is told nothing changed below the boundary when something
// did. Until the seal expires the file is not seen; once it does, the
// listing covers the whole folder and the file is accounted for.
func TestADeafFileSystemCostsTheSealAndNotTheFile(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	clock := sealClock(t, src)
	offset, boundary := sealed(t, bucket, src)
	bucket.deafen(t.Context(), boundary)

	// A file for a day that is finished with, dated as that day: below the
	// watermark by its time and below the boundary by its key.
	bucket.write(t, "day=01/aa.jsonl", 99, time.Now().Add(-24*time.Hour))

	if _, err := src.Latest(t.Context(), offset); err != nil {
		t.Fatalf("a check while the seal held: %v", err)
	}
	if got := listedFrom(t, bucket); got != boundary {
		t.Fatalf("listed from %q, want the seal at %q still in force", got, boundary)
	}

	*clock = clock.Add(sealFor)
	_, err := src.Latest(t.Context(), offset)
	if got := listedFrom(t, bucket); got != "" {
		t.Fatalf("listed from %q after %s, want the whole folder", got, sealFor)
	}
	// This source keeps no read set, so noticing the file is all it can
	// do; with one the same listing reads it.
	if err == nil {
		t.Error("a file added below the watermark went unnoticed after the seal expired")
	}
}

// wholeRevision makes the bucket answer Revision as well, so that the idle
// check and the seal run together, as they do over a local folder.
type wholeRevision struct{ *rangeBucket }

func (bucket wholeRevision) Revision(ctx context.Context, _, _ string) (string, error) {
	return bucket.RevisionBelow(ctx, "\xff", "")
}

// TestAChangeInPlaceIsNoticedWithinOneInterval. Appending to a file moves
// no directory, so only a listing of the whole folder sees it. The idle
// check and the seal both put that listing off, each for one interval. The
// two must not add up: a listing that starts at a seal has not looked at
// the sealed files, so it may not restart the idle check's interval.
func TestAChangeInPlaceIsNoticedWithinOneInterval(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(wholeRevision{bucket})
	now := time.Now()
	clock := func() time.Time { return now }
	concrete := src.(*source[entry])
	concrete.seals.clock, concrete.idle.clock = clock, clock

	old := now.Add(-24 * time.Hour)
	var offset typed.Offset
	write := func(key string, number int64) {
		bucket.write(t, key, number, old.Add(time.Duration(number)*time.Minute))
		offset = mustLatest(t, src, offset)
	}
	write("day=01/a.jsonl", 1)
	write("day=02/a.jsonl", 2)
	write("day=02/b.jsonl", 3)
	write("day=02/c.jsonl", 4) // confirms the seal offset the end of day=01
	looked := now              // the last listing of the whole folder

	// New files keep coming, so the source goes on listing from the seal,
	// and then it is idle.
	bucket.boundaries()
	now = looked.Add(sealFor - time.Second)
	write("day=02/d.jsonl", 5)
	offset = mustLatest(t, src, offset)
	for _, from := range bucket.boundaries() {
		if from != "day=01/a.jsonl" {
			t.Fatalf("a listing started at %q, want the seal: the test proves nothing", from)
		}
	}

	bucket.writeText(t, "day=01/a.jsonl", `{"id":1}`+"\n"+`{"id":6}`+"\n", old.Add(time.Minute))
	now = looked.Add(sealFor)
	if _, err := src.Latest(t.Context(), offset); err == nil {
		t.Errorf("a file changed in place was not noticed %s after the last listing of the whole folder", sealFor)
	}
}

// TestAFileThatArrivesBehindAListingIsFound. The listing that confirms a
// boundary has passed day=01 when a file lands there, and a freshness check
// then looks at the same source, as it may at any time. The check's token
// is from after the arrival and covers it. It must not vouch for the
// listing that missed the file.
func TestAFileThatArrivesBehindAListingIsFound(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	old := time.Now().Add(-24 * time.Hour)
	var offset typed.Offset
	for index, key := range []string{"day=01/b.jsonl", "day=02/a.jsonl", "day=02/b.jsonl"} {
		bucket.write(t, key, int64(index+1), old.Add(time.Duration(index)*time.Minute))
		offset = mustLatest(t, src, offset)
	}
	ran := false
	bucket.duringKey, bucket.during = "day=02/", func() {
		ran = true
		bucket.write(t, "day=01/a.jsonl", 99, time.Now())
		if _, err := backlogOf(t, src, offset); err != nil {
			t.Error(err)
		}
	}
	if next := mustLatest(t, src, offset); string(next) != string(offset) {
		t.Fatal("the listing saw the file: it did not arrive behind it")
	}
	if !ran {
		t.Fatal("no file arrived during the listing")
	}
	next := mustLatest(t, src, offset)
	if got := mustRead(t, src, offset, next); len(got) != 1 || got[0] != 99 {
		t.Fatalf("the next epoch read %v, want the file that arrived behind the last listing", got)
	}
}

// TestPlanningAnEpochAgainKeepsTheSeal. The service plans an epoch to see
// whether there is work to do, and then the engine plans the same one from
// the same offset. A check from an offset further back is another matter,
// and must neither use the seal nor lose it.
func TestPlanningAnEpochAgainKeepsTheSeal(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	offset, boundary := sealed(t, bucket, src)
	bucket.write(t, "day=02/c.jsonl", 50, time.Now())
	planned := mustLatest(t, src, offset)
	if got := listedFrom(t, bucket); got != boundary {
		t.Fatalf("the first plan listed from %q, want %q", got, boundary)
	}
	if again := mustLatest(t, src, offset); string(again) != string(planned) {
		t.Fatalf("planned twice from one offset: %s, then %s", planned, again)
	}
	if got := listedFrom(t, bucket); got != boundary {
		t.Errorf("the second plan listed from %q, want %q", got, boundary)
	}
	if waiting, err := backlogOf(t, src, nil); err != nil || waiting != 5 {
		t.Fatalf("the backlog from the start is %d files, %v, want all 5", waiting, err)
	}
	if got := listedFrom(t, bucket); got != "" {
		t.Errorf("the check from the start listed from %q, want the whole folder", got)
	}
	mustLatest(t, src, planned)
	if got := listedFrom(t, bucket); got != boundary {
		t.Errorf("the next epoch listed from %q, want %q still", got, boundary)
	}
}

// checkSeal checks what a seal says against the folder as it is: the files
// at or below the boundary are the ones that both of its offsets count in
// their summary of what lies below the watermark, no more and no fewer.
func checkSeal(t *testing.T, bucket *rangeBucket, src typed.Source[entry]) {
	t.Helper()
	cache := &src.(*source[entry]).seals
	if cache.boundary.after == "" {
		return
	}
	for _, offset := range []typed.Offset{cache.from, cache.reached} {
		state := readOffset(t, offset)
		var found summary
		for info, err := range bucket.timedBucket.List(t.Context(), "") {
			if err != nil {
				t.Fatal(err)
			}
			if info.Key > cache.boundary.after {
				break
			}
			if read := entryOf(info); !read.position().atOrBelow(state.Through) || contains(state.Recent, read.Key) {
				t.Fatalf("%s is under the seal at %q, but the offset does not count it below its watermark: %s", info.Key, cache.boundary.after, offset)
			}
			found.Count++
			found.Digest += digestOf(entryOf(info))
		}
		if found != cache.boundary.summary {
			t.Fatalf("the seal at %q says %+v, the folder holds %+v", cache.boundary.after, cache.boundary.summary, found)
		}
	}
}

// TestSealedListingsReadWhatWholeListingsRead runs random arrivals, late
// and back-dated ones and deletions against a source that seals and one
// over the same files that cannot. Every epoch of the two must read the
// same files, and a replay of the history must read each file once.
func TestSealedListingsReadWhatWholeListingsRead(t *testing.T) {
	skipped := 0
	for seed := range uint64(40) {
		random := rand.New(rand.NewPCG(seed, 1))
		bucket := newRangeBucket()
		opts := []Option{}
		if seed%3 == 1 {
			opts = append(opts, MaxFilesPerEpoch(2))
		}
		sealing, whole := sourceOver(bucket, opts...), sourceOver(bucket.timedBucket, opts...)
		withReadSet(t, sealing)
		withReadSet(t, whole)
		start := time.Now().Add(-24 * time.Hour)
		var sealedAt, wholeAt typed.Offset
		var removed []string
		live := map[string]int64{}
		for step := range 60 {
			number := int64(step + 1)
			day := 1 + step/10
			when := start.Add(time.Duration(step) * time.Minute)
			switch choice := random.IntN(10); {
			case choice < 5: // the folder being filled
			case choice < 6: // late, for a day that is finished with
				day = random.IntN(day + 1)
			case choice < 7: // the same, with an old modification time
				day = random.IntN(day + 1)
				when = start.Add(-time.Duration(step) * time.Minute)
			case choice < 8 && len(live) > 4: // a file already read is removed
				for _, key := range slices.Sorted(maps.Keys(live)) {
					if live[key] < 0 {
						if err := bucket.Delete(t.Context(), key); err != nil {
							t.Fatal(err)
						}
						delete(live, key)
						removed = append(removed, key)
						break
					}
				}
				day = 0
			default:
				day = 0 // nothing arrives
			}
			if day > 0 {
				key := fmt.Sprintf("day=%02d/%02d-%02d.jsonl", day, random.IntN(100), step)
				bucket.write(t, key, number, when)
				live[key] = number
			}
			bucket.boundaries()
			sealedNext, wholeNext := mustLatest(t, sealing, sealedAt), mustLatest(t, whole, wholeAt)
			for _, from := range bucket.boundaries() {
				if from != "" {
					skipped++
				}
			}
			sealedRows, wholeRows := mustRead(t, sealing, sealedAt, sealedNext), mustRead(t, whole, wholeAt, wholeNext)
			if !slices.Equal(sealedRows, wholeRows) {
				t.Fatalf("seed %d step %d: sealed listings read %v, whole ones %v", seed, step, sealedRows, wholeRows)
			}
			for key, read := range live {
				if slices.Contains(sealedRows, read) {
					live[key] = -read // read, so it may be removed
				}
			}
			sealedAt, wholeAt = sealedNext, wholeNext
			checkSeal(t, bucket, sealing)
		}
		if got, want := readOffset(t, sealedAt), readOffset(t, wholeAt); got.Below != want.Below || got.Read != want.Read {
			t.Fatalf("seed %d: the offsets differ: sealed %+v, whole %+v", seed, got, want)
		}
		if len(removed) > 0 {
			continue // a removed file cannot be replayed
		}
		rows := mustRead(t, sealing, nil, sealedAt)
		slices.Sort(rows)
		if len(slices.Compact(slices.Clone(rows))) != len(rows) || int64(len(rows)) != readOffset(t, sealedAt).Read {
			t.Fatalf("seed %d: the replay read %v, want each of %d files once", seed, rows, readOffset(t, sealedAt).Read)
		}
	}
	if skipped < 100 {
		t.Errorf("only %d listings started at a seal: the test compares whole listings with whole listings", skipped)
	}
}

// TestAFileStillSettlingIsNotSealedOver. A late file inside its settle
// window is listed and left alone. Nothing marks the moment the window
// ends, so no boundary may pass the file before it has been read.
func TestAFileStillSettlingIsNotSealedOver(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket, SettleFor(time.Hour))
	withReadSet(t, src)
	offset, _ := sealed(t, bucket, src)
	bucket.write(t, "day=01/aa.jsonl", 99, time.Now())
	for range 4 {
		if next := mustLatest(t, src, offset); string(next) != string(offset) {
			t.Fatal("a file inside its settle window was read")
		}
	}
	bucket.mutex.Lock()
	bucket.times["day=01/aa.jsonl"] = time.Now().Add(-2 * time.Hour)
	bucket.mutex.Unlock()
	next := mustLatest(t, src, offset)
	if got := mustRead(t, src, offset, next); len(got) != 1 || got[0] != 99 {
		t.Fatalf("after its settle window the epoch read %v, want the late file", got)
	}
}

// TestAnUnseenFileDoesNotUpsetTheSummary. The file system shows nothing of
// a file that landed under the seal, and a second one lands above it, where
// the listing sees it. Looking for the second finds both. The summary the
// offset then keeps must count neither until the watermark passes them, or
// every later listing would disagree with it and look again.
func TestAnUnseenFileDoesNotUpsetTheSummary(t *testing.T) {
	bucket := newRangeBucket()
	src := sourceOver(bucket)
	withReadSet(t, src)
	offset, boundary := sealed(t, bucket, src)
	before := readOffset(t, offset).Below
	bucket.deafen(t.Context(), boundary)
	old := time.Now().Add(-48 * time.Hour)
	bucket.write(t, "day=01/aa.jsonl", 98, old)
	bucket.write(t, "day=02/aa.jsonl", 99, old)

	next := mustLatest(t, src, offset)
	if got := mustRead(t, src, offset, next); !slices.Equal(got, []int64{98, 99}) {
		t.Fatalf("the epoch read %v, want both late files", got)
	}
	if after := readOffset(t, next).Below; after.Count < before.Count {
		t.Errorf("the summary went from %+v to %+v: it lost files that are still there", before, after)
	}
	checkSeal(t, bucket, src)
}
