package storage_test

import (
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/storagetest"
)

func TestMemContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket { return storage.NewMem() })
}

func TestLocalContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		b, err := storage.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return b
	}, storagetest.Rejects(storage.ValidateLocalKey))
}

// plainBucket hides the wrapped bucket's OpenRange method, so that it is a
// Bucket and nothing more. It stands for a backend that cannot read byte
// ranges: storage.OpenRange must then read from the start of the object.
type plainBucket struct{ storage.Bucket }

func TestNoRangeOpenerContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		bucket := plainBucket{storage.NewMem()}
		if _, ok := storage.Bucket(bucket).(storage.RangeOpener); ok {
			t.Fatal("plainBucket implements RangeOpener, so this test proves nothing")
		}
		return bucket
	})
}

func TestSubContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		parent := storage.NewMem()
		// Noise beside and around the prefix must stay invisible.
		ctx := t.Context()
		for _, k := range []string{"pre", "pre/fixx", "pre-fix/a", "aaa"} {
			if err := parent.Put(ctx, k, strings.NewReader("noise")); err != nil {
				t.Fatal(err)
			}
		}
		b, err := storage.Sub(parent, "pre/fix")
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

func TestLocalSubContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		parent, err := storage.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		b, err := storage.Sub(parent, "nested/root")
		if err != nil {
			t.Fatal(err)
		}
		return b
	}, storagetest.Rejects(storage.ValidateLocalKey))
}

func TestValidateKey(t *testing.T) {
	for _, k := range []string{"a", "a/b", "a.b", ".hidden", "...", "a b", "日本"} {
		if err := storage.ValidateKey(k); err != nil {
			t.Errorf("ValidateKey(%q) = %v, want nil", k, err)
		}
	}
	for _, k := range []string{"", "/a", "a/", "a//b", ".", "..", "a/./b", "a/../b", "a\\b", "\x00", "\xff"} {
		if err := storage.ValidateKey(k); !errors.Is(err, storage.ErrInvalidKey) {
			t.Errorf("ValidateKey(%q) = %v, want ErrInvalidKey", k, err)
		}
	}
}

func TestLocalLayout(t *testing.T) {
	dir := t.TempDir()
	b, err := storage.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := b.Put(ctx, "a/b/c.txt", strings.NewReader("hi")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "a", "b", "c.txt"))
	if err != nil || string(data) != "hi" {
		t.Fatalf("file content = %q, %v", data, err)
	}
	// Temporary files are cleaned up and hidden.
	tmp, _ := os.ReadDir(filepath.Join(dir, ".storage-tmp"))
	if len(tmp) != 0 {
		t.Errorf("temporary files left behind: %v", tmp)
	}
	if err := b.Put(ctx, ".storage-tmp/x", strings.NewReader("")); !errors.Is(err, storage.ErrInvalidKey) {
		t.Errorf("Put into reserved directory: %v, want ErrInvalidKey", err)
	}
	// Deleting the last object prunes empty directories.
	if err := b.Delete(ctx, "a/b/c.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a")); !os.IsNotExist(err) {
		t.Errorf("empty directory not pruned: %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("root removed: %v", err)
	}
}

func TestLocalMissingRoot(t *testing.T) {
	b, err := storage.NewLocal(filepath.Join(t.TempDir(), "does", "not", "exist"))
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range b.List(t.Context(), "") {
		t.Fatalf("List of missing root yielded %v", err)
	}
	if err := b.Put(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatalf("Put creates the root: %v", err)
	}
}

func TestLocalForeignFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "in"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"in/1.json", "in/2.json"} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(dir, "in", "1.json"), filepath.Join(dir, "in", "link.json")); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing"), filepath.Join(dir, "in", "dangling")); err != nil {
		t.Fatal(err)
	}
	// A link to a directory, here a cycle back to the root, is not followed.
	if err := os.Symlink(dir, filepath.Join(dir, "in", "loop")); err != nil {
		t.Fatal(err)
	}
	b, _ := storage.NewLocal(dir)
	var keys []string
	for info, err := range b.List(t.Context(), "in/") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	if want := []string{"in/1.json", "in/2.json", "in/link.json"}; !slices.Equal(keys, want) {
		t.Errorf("List = %q, want %q", keys, want)
	}
}

func TestOpen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()

	bare, err := storage.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := bare.Put(ctx, "x", strings.NewReader("bare")); err != nil {
		t.Fatal(err)
	}
	fileURL := (&url.URL{Scheme: "file", Path: filepath.ToSlash(dir)}).String()
	if !strings.HasPrefix(fileURL, "file:///") {
		fileURL = "file:///" + strings.TrimPrefix(fileURL, "file://")
	}
	viaURL, err := storage.Open(ctx, fileURL)
	if err != nil {
		t.Fatalf("Open(%q): %v", fileURL, err)
	}
	if _, err := viaURL.Stat(ctx, "x"); err != nil {
		t.Errorf("file URL does not see bare-path object: %v", err)
	}

	m1, err := storage.Open(ctx, "mem://"+t.Name())
	if err != nil {
		t.Fatal(err)
	}
	m2, err := storage.Open(ctx, "mem://"+t.Name()+"/sub/dir/")
	if err != nil {
		t.Fatal(err)
	}
	if err := m2.Put(ctx, "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := m1.Stat(ctx, "sub/dir/k"); err != nil {
		t.Errorf("same mem name is not the same bucket: %v", err)
	}
	other, _ := storage.Open(ctx, "mem://"+t.Name()+"-other")
	if _, err := other.Stat(ctx, "sub/dir/k"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("different mem names share objects: %v", err)
	}
}

func TestOpenErrors(t *testing.T) {
	ctx := t.Context()
	cases := map[string]string{
		"":                     "empty URL",
		"file://host/x":        "host",
		"file:///x?y=1":        "query",
		"mem://":               "needs a name",
		"mem://x?y=1":          "query",
		"mem://x/../y":         "invalid key",
		"ftp://server/x":       "unsupported URL scheme",
		"s3://bucket/prefix":   "storage/s3",
		"gopher://%zz":         "parse URL",
		"file:///tmp?a=b#frag": "query",
	}
	for u, want := range cases {
		_, err := storage.Open(ctx, u)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Open(%q) error = %v, want it to mention %q", u, err, want)
		}
	}
}

var (
	registerOnce sync.Once
	openedURL    atomic.Pointer[url.URL]
)

func TestRegister(t *testing.T) {
	registerOnce.Do(func() {
		storage.Register("testscheme", func(ctx context.Context, u *url.URL) (storage.Bucket, error) {
			openedURL.Store(u)
			return storage.NewMem(), nil
		})
	})
	openedURL.Store(nil)
	if _, err := storage.Open(t.Context(), "TestScheme://h/p"); err != nil {
		t.Fatalf("registered opener: %v", err)
	}
	if u := openedURL.Load(); u == nil || u.Host != "h" || u.Path != "/p" {
		t.Errorf("opener got %v", u)
	}
	for _, scheme := range []string{"testscheme", "mem", "file"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Register(%q) did not panic", scheme)
				}
			}()
			storage.Register(scheme, func(context.Context, *url.URL) (storage.Bucket, error) { return nil, nil })
		}()
	}
}

func TestLocalNameFolding(t *testing.T) {
	b, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const nfc, nfd = "caf\xc3\xa9", "cafe\xcc\x81"
	for _, k := range []string{"dir/x", nfc} {
		if err := b.Put(ctx, k, strings.NewReader(k)); err != nil {
			t.Fatal(err)
		}
	}
	_, err = b.Stat(ctx, "DIR/X")
	if found := err == nil; found != b.CaseInsensitive() {
		t.Errorf("CaseInsensitive() = %v, but Stat(DIR/X) found=%v (%v)", b.CaseInsensitive(), found, err)
	}
	_, err = b.Stat(ctx, nfd)
	if found := err == nil; found != b.NormalizesUnicode() {
		t.Errorf("NormalizesUnicode() = %v, but Stat(NFD) found=%v (%v)", b.NormalizesUnicode(), found, err)
	}
	t.Logf("case-insensitive=%v normalizes-unicode=%v", b.CaseInsensitive(), b.NormalizesUnicode())
	// Whatever the file system does, List returns only written spellings.
	var keys []string
	for info, err := range b.List(ctx, "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	if want := []string{nfc, "dir/x"}; !slices.Equal(keys, want) {
		t.Errorf("List = %q, want %q", keys, want)
	}
	if _, err := os.ReadDir(filepath.Join(b.Root(), ".storage-tmp")); err != nil {
		t.Errorf("probe directory: %v", err)
	}
}

// A reader that has an object open must not stop Delete, nor a new Put of
// the same key, and keeps reading what it opened. On Windows this needs
// the reader to share delete access.
func TestLocalDeleteWhileOpen(t *testing.T) {
	b, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := b.Put(ctx, "d/k", strings.NewReader("old")); err != nil {
		t.Fatal(err)
	}
	r, err := b.Open(ctx, "d/k")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := b.Delete(ctx, "d/k"); err != nil {
		t.Fatalf("Delete while open: %v", err)
	}
	if _, err := b.Stat(ctx, "d/k"); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("Stat after Delete: %v, want ErrNotExist", err)
	}
	if err := b.Put(ctx, "d/k", strings.NewReader("new")); err != nil {
		t.Fatalf("Put after Delete while open: %v", err)
	}
	got, err := io.ReadAll(r)
	if err != nil || string(got) != "old" {
		t.Fatalf("open reader read %q, %v; want old", got, err)
	}
}

func TestLocalLongKeys(t *testing.T) {
	b, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	longSeg := "a/" + strings.Repeat("s", 300) + "/b"
	if err := storage.ValidateKey(longSeg); err != nil {
		t.Fatal(err)
	}
	check := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, storage.ErrInvalidKey) || !strings.Contains(err.Error(), "too long") {
			t.Errorf("%s with a 300-byte segment: err = %v, want ErrInvalidKey (too long)", op, err)
		}
	}
	check("Put", b.Put(ctx, longSeg, strings.NewReader("x")))
	check("PutIfAbsent", b.PutIfAbsent(ctx, longSeg, strings.NewReader("x")))
	_, err = b.Stat(ctx, longSeg)
	check("Stat", err)
	_, err = b.Open(ctx, longSeg)
	check("Open", err)
	check("Delete", b.Delete(ctx, longSeg))

	// A 1024-byte key of short segments either works or is ErrInvalidKey
	// (it exceeds PATH_MAX on macOS once the root is added).
	maxKey := strings.Repeat("abcdefghi/", 102) + "abcd"
	if len(maxKey) != storage.MaxKeyLen {
		t.Fatalf("len = %d", len(maxKey))
	}
	switch err := b.Put(ctx, maxKey, strings.NewReader("x")); {
	case err == nil:
		if _, err := b.Stat(ctx, maxKey); err != nil {
			t.Errorf("Stat after Put: %v", err)
		}
	case !errors.Is(err, storage.ErrInvalidKey):
		t.Errorf("Put of a 1024-byte key: %v, want nil or ErrInvalidKey", err)
	}
}

func TestOpenReadOnly(t *testing.T) {
	root := t.TempDir()
	path := (&url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(root), "/")}).String()
	var opened bool
	ctx := storage.WithOpener(t.Context(), func(ctx context.Context, location string) (storage.Bucket, error) {
		opened = true
		return storage.OpenDefault(ctx, location)
	})
	bucket, err := storage.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if !opened {
		t.Fatal("skipped the context opener")
	}
	for _, err := range []error{
		bucket.Put(ctx, "key", strings.NewReader("value")),
		bucket.PutIfAbsent(ctx, "key", strings.NewReader("value")),
		bucket.Delete(ctx, "key"),
	} {
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("write error = %v, want permission denied", err)
		}
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("inspection left files in an empty directory: %v, %v", entries, err)
	}
}
