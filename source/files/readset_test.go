package files

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// withReadSet gives a source somewhere to keep its read set, as the engine
// does at every start, and returns that bucket.
func withReadSet(t *testing.T, src typed.Source[entry]) storage.Bucket {
	t.Helper()
	area := storage.NewMem()
	attachReadSet(t, src, area)
	return area
}

func attachReadSet(t *testing.T, src typed.Source[entry], area storage.Bucket) {
	t.Helper()
	keeper, ok := src.(interface{ UseCheckpointArea(storage.Bucket) })
	if !ok {
		t.Fatalf("%T keeps no read set", src)
	}
	keeper.UseCheckpointArea(area)
}

// segmentCount returns how many segments the area holds.
func segmentCount(t *testing.T, area storage.Bucket) int {
	t.Helper()
	count := 0
	for info, err := range area.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(info.Key, segmentSuffix) {
			count++
		}
	}
	return count
}

// TestBackDatedFileIsRead is the point of the read set. A file that
// arrives with an old modification time lands below the watermark, where
// the offset alone cannot place it. The read set names what was read
// there, so the file is read in the next epoch instead of failing the
// pipeline.
func TestBackDatedFileIsRead(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "b.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	mustRead(t, src, nil, first)
	bucket.write(t, "c.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	mustRead(t, src, first, second)
	state := readOffset(t, second)
	if state.Below.Count != 1 || len(state.Segments) != 1 {
		t.Fatalf("after two epochs the offset is %+v, want one file below the watermark and one segment", state)
	}

	// The file a writer that kept an old modification time leaves behind.
	bucket.write(t, "a.jsonl", 3, now.Add(-2*time.Hour))
	files, bytes, oldest, err := src.(interface {
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	}).Backlog(t.Context(), second)
	if err != nil || files != 1 || bytes == 0 {
		t.Fatalf("Backlog after a back-dated file = %d files, %d bytes, %v; want one file waiting", files, bytes, err)
	}
	// The back-dated file is what waits, so it is also what the backlog
	// age counts from: the old modification time, not the time it was
	// noticed.
	if !oldest.Equal(now.Add(-2 * time.Hour)) {
		t.Errorf("Backlog dated the back-dated file %s, want its own modification time %s",
			oldest, now.Add(-2*time.Hour))
	}
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 3 {
		t.Fatalf("the epoch after a back-dated file read %v, want [3]", got)
	}

	// Exactly once: the next epoch finds nothing, and a replay of the
	// whole history reads each file once.
	if fourth := mustLatest(t, src, third); string(fourth) != string(third) {
		t.Fatalf("the epoch after the back-dated file was read found more work: %s", fourth)
	}
	if got := mustRead(t, src, nil, third); len(got) != 3 || got[0] != 3 || got[1] != 1 || got[2] != 2 {
		t.Fatalf("replay of the history read %v, want the three rows in key order", got)
	}
}

// TestBackDatedFilesArriveInKeyOrder: a thousand files that arrive at once
// below the watermark are read in key order, whatever the order the
// listing or the clock puts them in, and each of them once.
func TestBackDatedFilesArriveInKeyOrder(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "z-first.jsonl", 0, now.Add(-time.Hour))
	offset := mustLatest(t, src, nil)
	mustRead(t, src, nil, offset)
	bucket.write(t, "z-second.jsonl", 1, now.Add(-30*time.Minute))
	offset = mustLatest(t, src, offset)
	mustRead(t, src, offset, offset)

	const arrivals = 200
	for i := range arrivals {
		bucket.write(t, fmt.Sprintf("old-%03d.jsonl", i), int64(100+i), now.Add(-2*time.Hour))
	}
	after := mustLatest(t, src, offset)
	got := mustRead(t, src, offset, after)
	if len(got) != arrivals {
		t.Fatalf("the epoch read %d rows, want %d", len(got), arrivals)
	}
	for i, id := range got {
		if id != int64(100+i) {
			t.Fatalf("row %d is %d, want the arrivals in key order", i, id)
		}
	}
	if next := mustLatest(t, src, after); string(next) != string(after) {
		t.Fatal("the epoch after the arrivals found more work")
	}
	if replay := mustRead(t, src, nil, after); len(replay) != arrivals+2 {
		t.Fatalf("replay of the history read %d rows, want %d", len(replay), arrivals+2)
	}
}

// TestBackDatedArrivalDoesNotDependOnCores: the files an epoch reads are
// decoded in parallel, so the epoch that takes a batch of arrivals must
// give the same offset and the same rows, in the same order, however many
// cores run it. (Not parallel: it sets GOMAXPROCS.)
func TestBackDatedArrivalDoesNotDependOnCores(t *testing.T) {
	was := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(was) })

	// One set of times for both runs: an offset records each file's
	// modification time, so two of them can only be compared when the
	// files behind them are the same files.
	now := time.Now()
	var offsets []string
	var reads [][]int64
	for _, procs := range []int{1, 8} {
		runtime.GOMAXPROCS(procs)
		bucket := newTimedBucket()
		src := sourceOver(bucket)
		withReadSet(t, src)

		bucket.write(t, "z-first.jsonl", 0, now.Add(-time.Hour))
		offset := mustLatest(t, src, nil)
		mustRead(t, src, nil, offset)
		bucket.write(t, "z-second.jsonl", 1, now.Add(-30*time.Minute))
		offset = mustLatest(t, src, offset)
		for i := range 50 {
			bucket.write(t, fmt.Sprintf("old-%03d.jsonl", i), int64(100+i), now.Add(-2*time.Hour))
		}
		after := mustLatest(t, src, offset)
		offsets = append(offsets, string(after))
		reads = append(reads, mustRead(t, src, offset, after))
	}
	if offsets[0] != offsets[1] {
		t.Fatalf("the offset differs by core count, from byte %d:\n 1: %s\n 8: %s",
			firstDifference(offsets[0], offsets[1]), around(offsets[0]), around(offsets[1]))
	}
	if !slices.Equal(reads[0], reads[1]) {
		t.Fatalf("the rows differ by core count:\n 1: %v\n 8: %v", reads[0], reads[1])
	}
}

// TestBackDatedFilesRespectTheEpochLimit: arrivals are input like any
// other, so a per-epoch limit splits them over epochs and every one of
// them is still read exactly once.
func TestBackDatedFilesRespectTheEpochLimit(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket, MaxFilesPerEpoch(3))
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "z.jsonl", 0, now.Add(-time.Hour))
	offset := mustLatest(t, src, nil)
	mustRead(t, src, nil, offset)
	bucket.write(t, "y.jsonl", 1, now.Add(-30*time.Minute))
	offset = mustLatest(t, src, offset)
	mustRead(t, src, offset, offset)

	const arrivals = 7
	for i := range arrivals {
		bucket.write(t, fmt.Sprintf("old-%d.jsonl", i), int64(100+i), now.Add(-2*time.Hour))
	}
	var read []int64
	for range 10 {
		next := mustLatest(t, src, offset)
		if string(next) == string(offset) {
			break
		}
		read = append(read, mustRead(t, src, offset, next)...)
		offset = next
	}
	if len(read) != arrivals {
		t.Fatalf("the epochs read %v, want all %d arrivals once", read, arrivals)
	}
	for i, id := range read {
		if id != int64(100+i) {
			t.Fatalf("read %v, want the arrivals in key order", read)
		}
	}
}

// TestBackDatedFileWaitsToSettle: an arrival is input like any other, so
// a settle window holds it until it has stopped changing. It must not be
// counted as covered by the watermark while it waits, or the next listing
// would agree with the summary and never look for it again.
func TestBackDatedFileWaitsToSettle(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket, SettleFor(time.Hour))
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "y.jsonl", 1, now.Add(-4*time.Hour))
	first := mustLatest(t, src, nil)
	mustRead(t, src, nil, first)
	bucket.write(t, "z.jsonl", 2, now.Add(-3*time.Hour))
	second := mustLatest(t, src, first)
	mustRead(t, src, first, second)
	if state := readOffset(t, second); state.Through.Key != "y.jsonl" {
		t.Fatalf("watermark at %+v, want it over y.jsonl", state.Through)
	}

	// Below the watermark, and still inside its settle window.
	bucket.write(t, "a.jsonl", 3, now.Add(-30*time.Minute))
	if third := mustLatest(t, src, second); string(third) != string(second) {
		t.Fatalf("an arrival inside its settle window was read: %s", third)
	}
	// Once it has settled it is read, exactly once.
	bucket.mutex.Lock()
	bucket.times["a.jsonl"] = now.Add(-2 * time.Hour)
	bucket.mutex.Unlock()
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 3 {
		t.Fatalf("the epoch after the arrival settled read %v, want [3]", got)
	}
	if fourth := mustLatest(t, src, third); string(fourth) != string(third) {
		t.Fatal("the arrival was read twice")
	}
}

// TestFileChangedBelowTheWatermarkIsNamed: with a read set the source can
// say which file below the watermark changed, which the summary alone
// cannot.
func TestFileChangedBelowTheWatermarkIsNamed(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "a.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	bucket.write(t, "b.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)

	bucket.writeText(t, "a.jsonl", `{"id":1}`+"\n"+`{"id":9}`+"\n", now.Add(-time.Hour))
	_, err := src.Latest(t.Context(), second)
	if err == nil || !strings.Contains(err.Error(), "file a.jsonl") || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("Latest after a file below the watermark changed = %v, want an error naming a.jsonl", err)
	}
}

// TestDeletedFileDoesNotHideAnArrival: a file removed below the watermark
// leaves the count where it was when another arrives there, so the
// summary alone would see nothing. The read set still finds the arrival.
func TestDeletedFileDoesNotHideAnArrival(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	withReadSet(t, src)
	now := time.Now()

	bucket.write(t, "b.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	mustRead(t, src, nil, first)
	bucket.write(t, "c.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	mustRead(t, src, first, second)

	if err := bucket.Delete(t.Context(), "b.jsonl"); err != nil {
		t.Fatal(err)
	}
	bucket.write(t, "a.jsonl", 3, now.Add(-2*time.Hour))
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 3 {
		t.Fatalf("the epoch read %v, want the arrival [3]", got)
	}
}

// TestReadSetCompacts: the offset must not grow with the history, and
// neither must the number of segments. Every key stays findable.
func TestReadSetCompacts(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	area := newTimedBucket()
	attachReadSet(t, src, area)
	start := time.Now().Add(-time.Hour)

	const epochs = 80
	var offset typed.Offset
	var widest int
	for i := range epochs {
		bucket.write(t, fmt.Sprintf("part-%03d.jsonl", i), int64(i), start.Add(time.Duration(i)*time.Second))
		offset = mustLatest(t, src, offset)
		widest = max(widest, len(readOffset(t, offset).Segments))
	}
	state := readOffset(t, offset)
	if widest > 3*readSetFanout {
		t.Fatalf("the offset held %d segments at its widest, want the compaction to keep it near the logarithm of %d", widest, epochs)
	}
	// The segments a compaction replaced are left alone until they are
	// older than the guard, so that a check of the source running beside
	// the engine cannot have one deleted under it. Once they are older,
	// the next compaction takes them.
	littered := segmentCount(t, area)
	retireSegments(t, src)
	for i := epochs; i < epochs+readSetFanout; i++ {
		bucket.write(t, fmt.Sprintf("part-%03d.jsonl", i), int64(i), start.Add(time.Duration(i)*time.Second))
		offset = mustLatest(t, src, offset)
	}
	state = readOffset(t, offset)
	// What is left is what the offset names, plus the segments the last
	// few compactions superseded, which are still inside the guard. The
	// point is that neither grows with the 80 epochs of history: before
	// the sweep the directory held one segment per epoch.
	live := segmentCount(t, area)
	if live >= littered {
		t.Fatalf("%d segments are on disk after a sweep, want fewer than the %d before it", live, littered)
	}
	if ceiling := len(state.Segments) + 4*readSetFanout; live > ceiling {
		t.Fatalf("%d segments are on disk, want at most the %d the offset names and one guard window more (%d)",
			live, len(state.Segments), ceiling)
	}
	set := &readSet{}
	set.use(area)
	known, err := set.keys(t.Context(), state.Segments)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(known)) != state.Below.Count {
		t.Fatalf("the read set holds %d keys, want the %d files below the watermark", len(known), state.Below.Count)
	}
	for i := range int(state.Below.Count) {
		if _, ok := known[fmt.Sprintf("part-%03d.jsonl", i)]; !ok {
			t.Fatalf("the read set lost part-%03d.jsonl", i)
		}
	}
}

// TestOffsetWithoutAReadSetAdoptsOne: an offset written before the read
// set existed names no segment. The first listing that agrees with its
// summary takes the files below the watermark as the first segment, and
// from then on a back-dated file is read like any other.
func TestOffsetWithoutAReadSetAdoptsOne(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "b.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	bucket.write(t, "c.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	if state := readOffset(t, second); len(state.Segments) != 0 || state.Below.Count != 1 {
		t.Fatalf("a source with nowhere to keep a read set wrote %+v, want no segment", state)
	}

	// The next run has a checkpoint area.
	withReadSet(t, src)
	bucket.write(t, "d.jsonl", 4, now.Add(-20*time.Minute))
	third := mustLatest(t, src, second)
	state := readOffset(t, third)
	if !state.readSetCovers() {
		t.Fatalf("the offset after the first epoch with an area is %+v, want it to name a read set", state)
	}
	bucket.write(t, "a.jsonl", 3, now.Add(-2*time.Hour))
	fourth := mustLatest(t, src, third)
	if got := mustRead(t, src, third, fourth); len(got) != 1 || got[0] != 3 {
		t.Fatalf("the epoch after a back-dated file read %v, want [3]", got)
	}
}

// TestBackDatedFileWithoutAReadSetIsLoud: a source that has nowhere to
// keep a read set cannot place a file below its watermark, and must say
// so rather than skip it.
func TestBackDatedFileWithoutAReadSetIsLoud(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "b.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	bucket.write(t, "c.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)

	bucket.write(t, "a.jsonl", 3, now.Add(-2*time.Hour)) // back-dated
	_, err := src.Latest(t.Context(), second)
	if err == nil || !strings.Contains(err.Error(), "at or below the read watermark") {
		t.Fatalf("Latest after a back-dated file = %v, want an error naming the watermark", err)
	}
	if _, _, _, err := src.(interface {
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	}).Backlog(t.Context(), second); err == nil {
		t.Fatal("Backlog after a back-dated file = nil, want an error")
	}
}

// TestSegmentRoundTrip: a segment is the keys and nothing else, so the
// same keys always give the same bytes and the same name.
func TestSegmentRoundTrip(t *testing.T) {
	entries := []readSetEntry{{Key: "b/two.jsonl", Digest: 2}, {Key: "a.jsonl", Digest: 1}, {Key: "a.jsonl", Digest: 1}}
	data := encodeSegment(sortEntries(entries))
	back, err := decodeSegment(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 2 || back[0].Key != "a.jsonl" || back[1].Key != "b/two.jsonl" || back[1].Digest != 2 {
		t.Fatalf("decoded %+v, want the two keys in order", back)
	}
	again := encodeSegment(sortEntries([]readSetEntry{{Key: "b/two.jsonl", Digest: 2}, {Key: "a.jsonl", Digest: 1}}))
	if segmentName(data) != segmentName(again) {
		t.Fatal("the same keys gave two segment names")
	}
	if _, err := decodeSegment(data[:len(data)-1]); err == nil {
		t.Fatal("a cut segment decoded")
	}
	torn := append([]byte(nil), data...)
	torn[segmentHeadSize+2]++
	if _, err := decodeSegment(torn); err == nil {
		t.Fatal("a changed segment decoded")
	}
}

// TestSweepKeepsRecentSegments: a sweep deletes the segments no offset
// names, and leaves alone the ones written just now, which a check of the
// source running beside it may be about to name.
func TestSweepKeepsRecentSegments(t *testing.T) {
	area := newTimedBucket()
	set := &readSet{}
	set.use(area)
	live, err := set.write(t.Context(), area, []readSetEntry{{Key: "live.jsonl"}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	old, err := set.write(t.Context(), area, []readSetEntry{{Key: "old.jsonl"}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := set.write(t.Context(), area, []readSetEntry{{Key: "fresh.jsonl"}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	area.mutex.Lock()
	area.times[old.ID] = time.Now().Add(-time.Hour)
	area.times[live.ID] = time.Now().Add(-time.Hour)
	area.mutex.Unlock()
	if err := set.sweep(t.Context(), area, []segmentRef{live}, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		ref  segmentRef
		kept bool
	}{{live, true}, {old, false}, {fresh, true}} {
		_, err := area.Stat(t.Context(), want.ref.ID)
		if (err == nil) != want.kept {
			t.Fatalf("segment %s kept = %v, want %v", want.ref.ID, err == nil, want.kept)
		}
	}
}

// firstDifference gives the index of the first byte two offsets differ
// at, or -1 when they are the same.
func firstDifference(left, right string) int {
	for i := range min(len(left), len(right)) {
		if left[i] != right[i] {
			return i
		}
	}
	if len(left) == len(right) {
		return -1
	}
	return min(len(left), len(right))
}

// around shortens an offset for a failure message: an offset holds an
// entry per recent file, which is pages of JSON.
func around(offset string) string {
	if len(offset) <= 200 {
		return offset
	}
	return offset[:200] + "..."
}

// retireSegments backdates the moment each segment waiting to be deleted
// stopped being named, so that the next compaction takes it. It is what
// waiting out sweepGuard would do, without the wait.
func retireSegments(t *testing.T, src typed.Source[entry]) {
	t.Helper()
	owner, ok := src.(*source[entry])
	if !ok {
		t.Fatalf("%T is not a files source", src)
	}
	set := &owner.set
	set.mutex.Lock()
	defer set.mutex.Unlock()
	if len(set.retiring) == 0 {
		t.Fatal("no segment is waiting to be deleted, so the sweep has nothing to show")
	}
	for id := range set.retiring {
		set.retiring[id] = time.Now().Add(-2 * sweepGuard)
	}
}
