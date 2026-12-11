package s3_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestBodilessNotFoundIsOnlyMissingForHead: a 404 with no S3 error body
// says nothing about the key unless the request was a HEAD, whose replies
// never have a body. Treating it as a missing key reads a log that stops
// short, or a folder that is not there, as the truth. The Error doc has
// said so all along; the code did not.
func TestBodilessNotFoundIsOnlyMissingForHead(t *testing.T) {
	bucket := oddServer(t, http.StatusNotFound, "")
	if _, err := bucket.Stat(t.Context(), "k"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat: %v, want ErrNotExist (a HEAD 404 has no body to tell more)", err)
	}
	if _, err := bucket.Open(t.Context(), "k"); errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open: %v matched ErrNotExist, but a bodiless 404 to a GET is not evidence the key is absent", err)
	}
	if err := bucket.Delete(t.Context(), "k"); errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Delete: %v matched ErrNotExist", err)
	}
	for _, err := range bucket.List(t.Context(), "") {
		if errors.Is(err, storage.ErrNotExist) {
			t.Errorf("List: %v matched ErrNotExist", err)
		}
	}
}
