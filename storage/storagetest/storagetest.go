// Package storagetest is a contract test suite for storage.Bucket
// implementations.
//
// A backend's test calls Run with a constructor that returns a new, empty
// bucket for each subtest:
//
//	func TestContract(t *testing.T) {
//		storagetest.Run(t, func(t *testing.T) storage.Bucket { return storage.NewMem() })
//	}
package storagetest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// An Option changes what Run expects of a bucket.
type Option func(*options)

type options struct {
	rejects func(key string) error
}

// Rejects says that the bucket cannot store some keys that ValidateKey
// allows: check returns ErrInvalidKey for each of them. For those keys
// every operation must fail with ErrInvalidKey; the other special keys
// must work as usual. The local backend on Windows uses it with
// storage.ValidateLocalKey.
func Rejects(check func(key string) error) Option {
	return func(o *options) { o.rejects = check }
}

// Run runs the Bucket contract tests as subtests of t. newBucket must return
// a new, empty bucket each time it is called.
func Run(t *testing.T, newBucket func(t *testing.T) storage.Bucket, opts ...Option) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	tests := []struct {
		name string
		fn   func(t *testing.T, b storage.Bucket)
	}{
		{"PutOpenStat", testPutOpenStat},
		{"OpenRange", testOpenRange},
		{"EmptyObject", testEmptyObject},
		{"LargeObject", testLargeObject},
		{"OpenReaderDoesNotBlock", testOpenReaderDoesNotBlock},
		{"PutReplaces", testPutReplaces},
		{"Missing", testMissing},
		{"PutIfAbsent", testPutIfAbsent},
		{"ConcurrentPutIfAbsent", testConcurrentPutIfAbsent},
		{"ConcurrentPut", testConcurrentPut},
		{"Delete", testDelete},
		{"ListOrder", testListOrder},
		{"ListPrefix", testListPrefix},
		{"ListEarlyStop", testListEarlyStop},
		{"ListFrom", testListFrom},
		{"ListFromFallback", func(test *testing.T, bucket storage.Bucket) { testListFrom(test, plainBucket{bucket}) }},
		{"ListFromEarlyStop", testListFromEarlyStop},
		{"ListInfo", testListInfo},
		{"SpecialKeys", func(t *testing.T, b storage.Bucket) { testSpecialKeys(t, b, o.rejects) }},
		{"InvalidKeys", testInvalidKeys},
		{"FailedReader", testFailedReader},
		{"CanceledContext", testCanceledContext},
		{"Sub", testSub},
		{"ConcurrentMixed", testConcurrentMixed},
		{"PutIfAbsentDeleteChurn", testPutIfAbsentDeleteChurn},
		{"ExactKeys", testExactKeys},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.fn(t, newBucket(t))
		})
	}
}

func put(t *testing.T, b storage.Bucket, key, content string) {
	t.Helper()
	if err := b.Put(t.Context(), key, strings.NewReader(content)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func read(t *testing.T, b storage.Bucket, key string) string {
	t.Helper()
	rc, err := b.Open(t.Context(), key)
	if err != nil {
		t.Fatalf("Open(%q): %v", key, err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %q: %v", key, err)
	}
	return string(data)
}

func list(t *testing.T, b storage.Bucket, prefix string) []string {
	t.Helper()
	var keys []string
	for info, err := range b.List(t.Context(), prefix) {
		if err != nil {
			t.Fatalf("List(%q): %v", prefix, err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

func testPutOpenStat(t *testing.T, b storage.Bucket) {
	put(t, b, "dir/obj.txt", "hello")
	if got := read(t, b, "dir/obj.txt"); got != "hello" {
		t.Errorf("content = %q, want %q", got, "hello")
	}
	info, err := b.Stat(t.Context(), "dir/obj.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Key != "dir/obj.txt" || info.Size != 5 || info.ModTime.IsZero() {
		t.Errorf("Stat = %+v, want key dir/obj.txt, size 5, non-zero ModTime", info)
	}
}

// testOpenRange holds every backend to the storage.OpenRange contract,
// whether it reads ranges itself or has them read from the start of the
// object.
func testOpenRange(test *testing.T, bucket storage.Bucket) {
	const content = "0123456789abcdefghij" // 20 bytes
	size := int64(len(content))
	put(test, bucket, "ranged", content)
	put(test, bucket, "nothing", "")

	readRange := func(key string, offset, length int64) string {
		test.Helper()
		reader, err := storage.OpenRange(test.Context(), bucket, key, offset, length)
		if err != nil {
			test.Fatalf("OpenRange(%q, %d, %d): %v", key, offset, length, err)
		}
		defer reader.Close()
		data, err := io.ReadAll(reader)
		if err != nil {
			test.Fatalf("read range (%q, %d, %d): %v", key, offset, length, err)
		}
		return string(data)
	}

	cases := []struct {
		name   string
		key    string
		offset int64
		length int64
		want   string
	}{
		{"middle", "ranged", 5, 4, content[5:9]},
		{"from the start", "ranged", 0, 3, content[:3]},
		{"the whole object", "ranged", 0, size, content},
		{"the last byte", "ranged", size - 1, 1, content[size-1:]},
		{"past the end", "ranged", 15, 1000, content[15:]},
		{"at the end", "ranged", size, 5, ""},
		{"beyond the end", "ranged", size + 100, 5, ""},
		{"an empty object", "nothing", 0, 5, ""},
	}
	for _, rangeCase := range cases {
		got := readRange(rangeCase.key, rangeCase.offset, rangeCase.length)
		if got != rangeCase.want {
			test.Errorf("%s: OpenRange(%q, %d, %d) = %q, want %q",
				rangeCase.name, rangeCase.key, rangeCase.offset, rangeCase.length, got, rangeCase.want)
		}
	}

	if _, err := storage.OpenRange(test.Context(), bucket, "no/such/key", 0, 10); !errors.Is(err, storage.ErrNotExist) {
		test.Errorf("OpenRange of a missing key: err = %v, want ErrNotExist", err)
	}

	// A bad offset or length is the caller's mistake, not a missing object.
	for _, bad := range []struct{ offset, length int64 }{{-1, 5}, {0, 0}, {0, -1}, {-2, 0}} {
		reader, err := storage.OpenRange(test.Context(), bucket, "ranged", bad.offset, bad.length)
		if err == nil {
			reader.Close()
			test.Errorf("OpenRange(%d, %d) succeeded, want an error", bad.offset, bad.length)
			continue
		}
		if !errors.Is(err, storage.ErrInvalidRange) {
			test.Errorf("OpenRange(%d, %d): err = %v, want ErrInvalidRange", bad.offset, bad.length, err)
		}
		if errors.Is(err, storage.ErrNotExist) {
			test.Errorf("OpenRange(%d, %d): err = %v, must not match ErrNotExist", bad.offset, bad.length, err)
		}
	}

	// The object is untouched by the reads above.
	if got := read(test, bucket, "ranged"); got != content {
		test.Errorf("Open after range reads = %q, want %q", got, content)
	}
}

func testEmptyObject(t *testing.T, b storage.Bucket) {
	put(t, b, "empty", "")
	if got := read(t, b, "empty"); got != "" {
		t.Errorf("content = %q, want empty", got)
	}
	info, err := b.Stat(t.Context(), "empty")
	if err != nil || info.Size != 0 {
		t.Errorf("Stat = %+v, %v; want size 0", info, err)
	}
	if err := b.PutIfAbsent(t.Context(), "empty2", bytes.NewReader(nil)); err != nil {
		t.Errorf("PutIfAbsent empty: %v", err)
	}
}

func testLargeObject(t *testing.T, b storage.Bucket) {
	data := make([]byte, 3<<20+17)
	for i := range data {
		data[i] = byte(i * 31)
	}
	if err := b.Put(t.Context(), "big", bytes.NewReader(data)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := read(t, b, "big"); got != string(data) {
		t.Errorf("large object content differs (len %d, want %d)", len(got), len(data))
	}
}

// testOpenReaderDoesNotBlock holds a partly read object open while using
// the bucket, as a slow consumer of a large file does.
func testOpenReaderDoesNotBlock(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	big := strings.Repeat("0123456789", 200_000)
	put(t, b, "big", big)
	rc, err := b.Open(ctx, "big")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	head := make([]byte, 10)
	if _, err := io.ReadFull(rc, head); err != nil || string(head) != "0123456789" {
		t.Fatalf("read head = %q, %v", head, err)
	}
	put(t, b, "other", "x")
	put(t, b, "big", "replaced")
	if _, err := b.Stat(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	if keys := list(t, b, ""); !slices.Equal(keys, []string{"big", "other"}) {
		t.Errorf("List = %q", keys)
	}
	// The open reader still sees the version it opened.
	rest, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if string(head)+string(rest) != big {
		t.Errorf("open reader saw a different version (len %d)", len(head)+len(rest))
	}
}

func testPutReplaces(t *testing.T, b storage.Bucket) {
	put(t, b, "k", "first version")
	put(t, b, "k", "second")
	if got := read(t, b, "k"); got != "second" {
		t.Errorf("content = %q, want %q", got, "second")
	}
	if keys := list(t, b, ""); !slices.Equal(keys, []string{"k"}) {
		t.Errorf("List = %q, want [k]", keys)
	}
}

func testMissing(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	if _, err := b.Open(ctx, "nope"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open missing: err = %v, want ErrNotExist", err)
	}
	if _, err := b.Stat(ctx, "no/such/key"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat missing: err = %v, want ErrNotExist", err)
	}
	put(t, b, "a/b/c", "x")
	// "a/b" is a prefix of a key, not an object.
	if _, err := b.Stat(ctx, "a/b"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat prefix: err = %v, want ErrNotExist", err)
	}
	if _, err := b.Open(ctx, "a/b"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open prefix: err = %v, want ErrNotExist", err)
	}
	if keys := list(t, b, "zzz"); len(keys) != 0 {
		t.Errorf("List(zzz) = %q, want none", keys)
	}
}

func testPutIfAbsent(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	if err := b.PutIfAbsent(ctx, "log/1", strings.NewReader("one")); err != nil {
		t.Fatalf("first PutIfAbsent: %v", err)
	}
	err := b.PutIfAbsent(ctx, "log/1", strings.NewReader("other"))
	if !errors.Is(err, storage.ErrExists) {
		t.Fatalf("second PutIfAbsent: err = %v, want ErrExists", err)
	}
	if got := read(t, b, "log/1"); got != "one" {
		t.Errorf("content = %q, want %q (must not be overwritten)", got, "one")
	}
	if err := b.Delete(ctx, "log/1"); err != nil {
		t.Fatal(err)
	}
	if err := b.PutIfAbsent(ctx, "log/1", strings.NewReader("again")); err != nil {
		t.Errorf("PutIfAbsent after Delete: %v", err)
	}
	if keys := list(t, b, "log/"); !slices.Equal(keys, []string{"log/1"}) {
		t.Errorf("List = %q, want [log/1]", keys)
	}
}

func testConcurrentPutIfAbsent(t *testing.T, b storage.Bucket) {
	const writers = 16
	for round := range 3 {
		key := fmt.Sprintf("claim/%d", round)
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			winners []int
		)
		start := make(chan struct{})
		for i := range writers {
			wg.Go(func() {
				<-start
				err := b.PutIfAbsent(t.Context(), key, strings.NewReader(fmt.Sprintf("writer %d", i)))
				switch {
				case err == nil:
					mu.Lock()
					winners = append(winners, i)
					mu.Unlock()
				case !errors.Is(err, storage.ErrExists):
					t.Errorf("writer %d: err = %v, want nil or ErrExists", i, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if len(winners) != 1 {
			t.Fatalf("round %d: %d winners %v, want exactly 1", round, len(winners), winners)
		}
		if got, want := read(t, b, key), fmt.Sprintf("writer %d", winners[0]); got != want {
			t.Errorf("round %d: content = %q, want the winner's %q", round, got, want)
		}
	}
}

func testConcurrentPut(t *testing.T, b storage.Bucket) {
	const writers = 8
	payload := func(i int) string { return strings.Repeat(string(rune('a'+i)), 64<<10) }
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			if err := b.Put(t.Context(), "shared", strings.NewReader(payload(i))); err != nil {
				t.Errorf("writer %d: %v", i, err)
			}
		})
	}
	// Readers must always see one whole version.
	for range 4 {
		wg.Go(func() {
			for range 10 {
				rc, err := b.Open(t.Context(), "shared")
				if errors.Is(err, storage.ErrNotExist) {
					continue
				}
				if err != nil {
					t.Errorf("Open: %v", err)
					return
				}
				data, err := io.ReadAll(rc)
				rc.Close()
				if err != nil {
					t.Errorf("read: %v", err)
					return
				}
				if !isWholeVersion(string(data), writers, payload) {
					t.Errorf("reader saw a torn object (len %d)", len(data))
					return
				}
			}
		})
	}
	wg.Wait()
	if got := read(t, b, "shared"); !isWholeVersion(got, writers, payload) {
		t.Errorf("final content is not one whole version (len %d)", len(got))
	}
}

func isWholeVersion(s string, n int, payload func(int) string) bool {
	for i := range n {
		if s == payload(i) {
			return true
		}
	}
	return false
}

func testDelete(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	put(t, b, "x/y/z", "1")
	put(t, b, "x/w", "2")
	if err := b.Delete(ctx, "x/y/z"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := b.Stat(ctx, "x/y/z"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat after Delete: err = %v, want ErrNotExist", err)
	}
	if err := b.Delete(ctx, "x/y/z"); err != nil {
		t.Errorf("Delete missing: %v, want nil", err)
	}
	if err := b.Delete(ctx, "never/existed"); err != nil {
		t.Errorf("Delete never-existing: %v, want nil", err)
	}
	if keys := list(t, b, ""); !slices.Equal(keys, []string{"x/w"}) {
		t.Errorf("List = %q, want [x/w]", keys)
	}
	// The key space freed by Delete is usable again, including as a prefix.
	put(t, b, "x/y/z2", "3")
	if got := read(t, b, "x/y/z2"); got != "3" {
		t.Errorf("content = %q, want 3", got)
	}
}

// orderKeys are chosen so that a naive depth-first directory walk would list
// them in the wrong order: '-' and '.' sort before '/', and '0' after it.
var orderKeys = []string{
	"a-b", "a.txt", "a/b", "a/b/c", "a0", "a/b-c", "a/b.d", "b", "a/bc", "a/a/a/a", "Z~",
}

func testListOrder(t *testing.T, b storage.Bucket) {
	for _, k := range orderKeys {
		if k == "a/b" {
			continue // cannot coexist with "a/b/c" on a file system
		}
		put(t, b, k, k)
	}
	want := slices.DeleteFunc(slices.Clone(orderKeys), func(k string) bool { return k == "a/b" })
	slices.Sort(want)
	if got := list(t, b, ""); !slices.Equal(got, want) {
		t.Errorf("List order:\n got %q\nwant %q", got, want)
	}
}

func testListPrefix(t *testing.T, b storage.Bucket) {
	keys := []string{"logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json", "logsX", "logs-old/1", "other/1"}
	for _, k := range keys {
		put(t, b, k, "x")
	}
	cases := []struct {
		prefix string
		want   []string
	}{
		{"", []string{"logs-old/1", "logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json", "logsX", "other/1"}},
		{"logs/", []string{"logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json"}},
		{"logs", []string{"logs-old/1", "logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json", "logsX"}},
		{"logs/2024", []string{"logs/2024/01.json", "logs/2024/02.json"}},
		{"logs/2024/0", []string{"logs/2024/01.json", "logs/2024/02.json"}},
		{"logs/2024/02.json", []string{"logs/2024/02.json"}},
		{"logs/2024/02.jsonx", nil},
		{"logs/20", []string{"logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json"}},
		{"nope/", nil},
		{"../", nil},
		{"/logs", nil},
		{"logs//", nil},
	}
	for _, c := range cases {
		if got := list(t, b, c.prefix); !slices.Equal(got, c.want) {
			t.Errorf("List(%q):\n got %q\nwant %q", c.prefix, got, c.want)
		}
	}
}

// plainBucket hides every optional capability of a bucket, so the same
// expectations run against storage.ListFrom's fallback (a full listing,
// filtered) as against a backend's own ranged listing. The two must not be
// told apart by their answers.
type plainBucket struct{ storage.Bucket }

// listFrom collects the keys storage.ListFrom yields.
func listFrom(test *testing.T, bucket storage.Bucket, prefix, after string) []string {
	test.Helper()
	var keys []string
	for info, err := range storage.ListFrom(test.Context(), bucket, prefix, after) {
		if err != nil {
			test.Fatalf("ListFrom(%q, %q): %v", prefix, after, err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

func testListFrom(test *testing.T, bucket storage.Bucket) {
	// "a/b" and "ab" sit either side of the '/' boundary, which is what a
	// walk that prunes directories has to get right: '/' is below every
	// letter, so "a/z" sorts below "ab" however long it is.
	keys := []string{"a/b", "a/c", "ab", "b", "logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json", "logsX"}
	for _, key := range keys {
		put(test, bucket, key, "x")
	}
	all := list(test, bucket, "")
	cases := []struct {
		prefix string
		after  string
		want   []string
	}{
		{"", "", all},
		{"", "\x00", all}, // below every key
		{"", "zzz", nil},  // above every key
		{"", "a", after(all, "a")},
		{"", "a/b", after(all, "a/b")},
		{"", "a/", after(all, "a/")}, // not a key: cuts the folder's start
		{"", "a/\xff", after(all, "a/\xff")},
		{"", "ab", after(all, "ab")},
		{"", "aa", after(all, "aa")}, // between "a/c" and "ab", names nothing
		{"logs/", "", []string{"logs/2024/01.json", "logs/2024/02.json", "logs/2025/01.json"}},
		{"logs/", "logs/2024/01.json", []string{"logs/2024/02.json", "logs/2025/01.json"}},
		{"logs/", "logs/2024/\xff", []string{"logs/2025/01.json"}},
		{"logs/", "logs/9", nil},
		{"logs", "logs/2025/01.json", []string{"logsX"}},
	}
	for _, testCase := range cases {
		got := listFrom(test, bucket, testCase.prefix, testCase.after)
		if !slices.Equal(got, testCase.want) {
			test.Errorf("ListFrom(%q, %q):\n got %q\nwant %q", testCase.prefix, testCase.after, got, testCase.want)
		}
	}
}

// after is the keys that sort strictly above boundary: what ListFrom must
// yield, worked out from a plain listing.
func after(keys []string, boundary string) []string {
	var out []string
	for _, key := range keys {
		if key > boundary {
			out = append(out, key)
		}
	}
	return out
}

func testListFromEarlyStop(test *testing.T, bucket storage.Bucket) {
	for i := range 5 {
		put(test, bucket, fmt.Sprintf("k/%d", i), "x")
	}
	var got []string
	for info, err := range storage.ListFrom(test.Context(), bucket, "", "k/1") {
		if err != nil {
			test.Fatalf("ListFrom: %v", err)
		}
		got = append(got, info.Key)
		if len(got) == 2 {
			break
		}
	}
	if want := []string{"k/2", "k/3"}; !slices.Equal(got, want) {
		test.Errorf("ListFrom stopped early: got %q, want %q", got, want)
	}
}

func testListEarlyStop(t *testing.T, b storage.Bucket) {
	for i := range 5 {
		put(t, b, fmt.Sprintf("k/%d", i), "x")
	}
	var got []string
	for info, err := range b.List(t.Context(), "k/") {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, info.Key)
		if len(got) == 2 {
			break
		}
	}
	if !slices.Equal(got, []string{"k/0", "k/1"}) {
		t.Errorf("got %q, want [k/0 k/1]", got)
	}
}

func testListInfo(t *testing.T, b storage.Bucket) {
	put(t, b, "f/one", "1")
	put(t, b, "f/three", "333")
	stat, err := b.Stat(t.Context(), "f/three")
	if err != nil {
		t.Fatal(err)
	}
	var infos []storage.ObjectInfo
	for info, err := range b.List(t.Context(), "f/") {
		if err != nil {
			t.Fatal(err)
		}
		infos = append(infos, info)
	}
	if len(infos) != 2 {
		t.Fatalf("listed %d objects, want 2", len(infos))
	}
	if infos[0].Size != 1 || infos[1].Size != 3 {
		t.Errorf("sizes = %d, %d; want 1, 3", infos[0].Size, infos[1].Size)
	}
	if infos[1].ModTime.IsZero() {
		t.Error("listed ModTime is zero")
	}
	if stat.ETag != "" && infos[1].ETag != stat.ETag {
		t.Errorf("listed ETag %q differs from Stat ETag %q", infos[1].ETag, stat.ETag)
	}
}

// specialKeys exercise URL encoding and file name handling.
var specialKeys = []string{
	"with space/file name.txt",
	"plus+and=equals&amp?q#frag",
	"percent%20literal",
	"unicode/日本語/ファイル",
	"emoji/😀",
	"tilde~under_score-dash.dot",
	"quotes'\"<>",
	"colon:semicolon;comma,",
	"star*bang!(paren)",
	".hidden/.file",
	"...",
	"a b/ c /d ",
}

func testSpecialKeys(t *testing.T, b storage.Bucket, rejects func(string) error) {
	var keys []string
	for _, k := range specialKeys {
		if rejects != nil && rejects(k) != nil {
			checkRejected(t, b, k)
			continue
		}
		keys = append(keys, k)
	}
	for _, k := range keys {
		put(t, b, k, "v:"+k)
	}
	for _, k := range keys {
		if got := read(t, b, k); got != "v:"+k {
			t.Errorf("Open(%q) = %q", k, got)
		}
		if _, err := b.Stat(t.Context(), k); err != nil {
			t.Errorf("Stat(%q): %v", k, err)
		}
	}
	want := slices.Sorted(slices.Values(keys))
	if got := list(t, b, ""); !slices.Equal(got, want) {
		t.Errorf("List:\n got %q\nwant %q", got, want)
	}
	if got := list(t, b, "with space/"); !slices.Equal(got, []string{"with space/file name.txt"}) {
		t.Errorf("List(with space/) = %q", got)
	}
	for _, k := range keys {
		if err := b.Delete(t.Context(), k); err != nil {
			t.Errorf("Delete(%q): %v", k, err)
		}
	}
	if got := list(t, b, ""); len(got) != 0 {
		t.Errorf("List after deleting all = %q", got)
	}
}

var invalidKeys = []string{
	"", "/abs", "trailing/", "a//b", "./a", "a/./b", "a/..", "../escape", "back\\slash", "nul\x00", "bad\xffutf8",
	strings.Repeat("k", storage.MaxKeyLen+1),
}

func testInvalidKeys(t *testing.T, b storage.Bucket) {
	for _, k := range invalidKeys {
		checkRejected(t, b, k)
	}
	if got := list(t, b, ""); len(got) != 0 {
		t.Errorf("invalid keys created objects: %q", got)
	}
}

// checkRejected checks that every operation on key fails with
// ErrInvalidKey.
func checkRejected(t *testing.T, b storage.Bucket, k string) {
	t.Helper()
	ctx := t.Context()
	check := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, storage.ErrInvalidKey) {
			t.Errorf("%s(%q): err = %v, want ErrInvalidKey", op, k, err)
		}
	}
	_, err := b.Open(ctx, k)
	check("Open", err)
	_, err = b.Stat(ctx, k)
	check("Stat", err)
	check("Put", b.Put(ctx, k, strings.NewReader("x")))
	check("PutIfAbsent", b.PutIfAbsent(ctx, k, strings.NewReader("x")))
	check("Delete", b.Delete(ctx, k))
}

type failingReader struct{ n int }

var errBoom = errors.New("boom")

func (f *failingReader) Read(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, errBoom
	}
	n := min(len(p), f.n)
	for i := range n {
		p[i] = 'x'
	}
	f.n -= n
	return n, nil
}

func testFailedReader(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	if err := b.Put(ctx, "new", &failingReader{n: 1000}); !errors.Is(err, errBoom) {
		t.Errorf("Put: err = %v, want the reader's error", err)
	}
	if err := b.PutIfAbsent(ctx, "new2", &failingReader{n: 10}); !errors.Is(err, errBoom) {
		t.Errorf("PutIfAbsent: err = %v, want the reader's error", err)
	}
	if got := list(t, b, ""); len(got) != 0 {
		t.Errorf("failed writes left objects: %q", got)
	}
	put(t, b, "old", "keep me")
	if err := b.Put(ctx, "old", &failingReader{n: 3}); err == nil {
		t.Error("Put with failing reader succeeded")
	}
	if got := read(t, b, "old"); got != "keep me" {
		t.Errorf("failed Put changed the object: %q", got)
	}
}

func testCanceledContext(t *testing.T, b storage.Bucket) {
	put(t, b, "k", "v")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.Put(ctx, "k2", strings.NewReader("v")); err == nil {
		t.Error("Put with canceled context succeeded")
	}
	if err := b.PutIfAbsent(ctx, "k3", strings.NewReader("v")); err == nil {
		t.Error("PutIfAbsent with canceled context succeeded")
	}
	if _, err := b.Stat(ctx, "k"); err == nil {
		t.Error("Stat with canceled context succeeded")
	}
	if rc, err := b.Open(ctx, "k"); err == nil {
		// A lazily-reading backend may fail on the first read instead.
		_, err = io.ReadAll(rc)
		rc.Close()
		if err == nil {
			t.Error("Open and read with canceled context succeeded")
		}
	}
	var listErr error
	for _, err := range b.List(ctx, "") {
		listErr = err
	}
	if listErr == nil {
		t.Error("List with canceled context yielded no error")
	}
	for _, k := range list(t, b, "") {
		if k != "k" {
			t.Errorf("canceled write created %q", k)
		}
	}
}

func testSub(t *testing.T, b storage.Bucket) {
	ctx := t.Context()
	sub, err := storage.Sub(b, "tables/orders/")
	if err != nil {
		t.Fatal(err)
	}
	put(t, sub, "_log/1.json", "c1")
	put(t, b, "tables/ordersX/other", "x")
	put(t, b, "tables/orders2", "x")
	if got := read(t, b, "tables/orders/_log/1.json"); got != "c1" {
		t.Errorf("parent sees %q", got)
	}
	if got := list(t, sub, ""); !slices.Equal(got, []string{"_log/1.json"}) {
		t.Errorf("sub List = %q, want [_log/1.json]", got)
	}
	info, err := sub.Stat(ctx, "_log/1.json")
	if err != nil || info.Key != "_log/1.json" {
		t.Errorf("sub Stat = %+v, %v", info, err)
	}
	if err := sub.PutIfAbsent(ctx, "_log/1.json", strings.NewReader("c1'")); !errors.Is(err, storage.ErrExists) {
		t.Errorf("sub PutIfAbsent existing: %v, want ErrExists", err)
	}
	nested, err := storage.Sub(sub, "_log")
	if err != nil {
		t.Fatal(err)
	}
	if got := read(t, nested, "1.json"); got != "c1" {
		t.Errorf("nested sub read %q", got)
	}
	if _, err := sub.Open(ctx, "../escape"); !errors.Is(err, storage.ErrInvalidKey) {
		t.Errorf("sub Open(../escape): %v, want ErrInvalidKey", err)
	}
	if err := sub.Delete(ctx, "_log/1.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Stat(ctx, "tables/orders/_log/1.json"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("parent Stat after sub Delete: %v", err)
	}
	if _, err := storage.Sub(b, "../x"); !errors.Is(err, storage.ErrInvalidKey) {
		t.Errorf("Sub(../x): %v, want ErrInvalidKey", err)
	}
}

// testConcurrentMixed runs writers, deleters and listers together; it exists
// to be run under the race detector.
func testConcurrentMixed(t *testing.T, b storage.Bucket) {
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 20 {
				key := fmt.Sprintf("mix/%d/%d", w, i%5)
				if err := b.Put(t.Context(), key, strings.NewReader(key)); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if i%3 == 0 {
					if err := b.Delete(t.Context(), key); err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
				}
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			for range 10 {
				var prev string
				for info, err := range b.List(t.Context(), "mix/") {
					if err != nil {
						t.Errorf("List: %v", err)
						return
					}
					if info.Key <= prev {
						t.Errorf("List not sorted: %q after %q", info.Key, prev)
					}
					prev = info.Key
				}
			}
		})
	}
	wg.Wait()
}

// testPutIfAbsentDeleteChurn has writers create and delete sibling keys in
// one directory, so that Delete keeps removing the directory a concurrent
// PutIfAbsent or Put is about to use. Each key belongs to one writer, so
// PutIfAbsent must always succeed.
func testPutIfAbsentDeleteChurn(t *testing.T, b storage.Bucket) {
	const writers, rounds = 8, 100
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			ctx := t.Context()
			key := fmt.Sprintf("d/e/%d", w)
			for i := range rounds {
				var err error
				if i%2 == 0 {
					err = b.PutIfAbsent(ctx, key, strings.NewReader("v"))
				} else {
					err = b.Put(ctx, key, strings.NewReader("v"))
				}
				if err != nil {
					t.Errorf("writer %d round %d: %v", w, i, err)
					return
				}
				if err := b.Delete(ctx, key); err != nil {
					t.Errorf("writer %d round %d: Delete: %v", w, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// testExactKeys checks that List matches keys byte for byte: keys that
// differ only in letter case or Unicode normalization form are different
// prefixes, even where a file system folds them.
func testExactKeys(t *testing.T, b storage.Bucket) {
	const nfc, nfd = "caf\xc3\xa9", "cafe\xcc\x81" // "café" composed and decomposed
	put(t, b, "Fold/x", "1")
	put(t, b, nfc+"/x", "2")
	cases := []struct {
		prefix string
		want   []string
	}{
		{"Fold/", []string{"Fold/x"}},
		{"fold/", nil},
		{"FOLD/X", nil},
		{"Fo", []string{"Fold/x"}},
		{"fo", nil},
		{nfc, []string{nfc + "/x"}},
		{nfd, nil},
		{"", []string{"Fold/x", nfc + "/x"}},
	}
	for _, c := range cases {
		if got := list(t, b, c.prefix); !slices.Equal(got, c.want) {
			t.Errorf("List(%q) = %q, want %q", c.prefix, got, c.want)
		}
	}
}
