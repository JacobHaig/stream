package crashfs

import (
	"io"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestInPlaceOf: an image put in place of a store answers at that store's
// URLs, takes the writes made there, and leaves the store as it was.
func TestInPlaceOf(t *testing.T) {
	write := func(location, content string) {
		t.Helper()
		bucket, err := storage.Open(t.Context(), location)
		if err != nil {
			t.Fatal(err)
		}
		if err := bucket.Put(t.Context(), "file", strings.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	read := func(location string) string {
		t.Helper()
		bucket, err := storage.Open(t.Context(), location)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := bucket.Open(t.Context(), "file")
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		content, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}

	recorder := New()
	location := recorder.URL("lake")
	write(location, "first")
	mark := recorder.Mark()
	write(location, "second")

	image := recorder.Image(mark, Kill, false)
	own := image.URL("lake")
	putBack := image.InPlaceOf(recorder)
	if got := image.URL("lake"); got != location {
		t.Errorf("the image is at %s, want %s", got, location)
	}
	if got := read(location); got != "first" {
		t.Errorf("read %q in place of the store, want the image's %q", got, "first")
	}
	write(location, "third")
	putBack()

	if got := read(location); got != "second" {
		t.Errorf("read %q from the store put back, want %q", got, "second")
	}
	if got := image.URL("lake"); got != own {
		t.Errorf("the image is at %s after it was put back, want %s", got, own)
	}
	if got := read(own); got != "third" {
		t.Errorf("read %q from the image, want %q", got, "third")
	}
	image.Forget()
	if _, err := storage.Open(t.Context(), own); err == nil {
		t.Error("the image still opens after it was forgotten")
	}
	if got := recorder.Len(); got != mark+1 {
		t.Errorf("the store recorded %d writes, want %d", got, mark+1)
	}
}
