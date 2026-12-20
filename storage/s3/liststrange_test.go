package s3_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage/s3"
)

// oddServer answers every request with the given status and body, whatever
// was asked: it stands for a proxy, a wrong endpoint or a store that is not
// S3 at all, which is what a misconfigured deployment reaches.
func oddServer(t *testing.T, status int, body string) *s3.Bucket {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		responseWriter.WriteHeader(status)
		if request.Method != http.MethodHead && body != "" {
			responseWriter.Write([]byte(body))
		}
	}))
	t.Cleanup(srv.Close)
	client, err := s3.New(s3.Config{
		Region: "us-east-1", Endpoint: srv.URL, PathStyle: true,
		Credentials:    s3.Credentials{AccessKeyID: "AK", SecretAccessKey: "sk"},
		RetryBaseDelay: time.Millisecond, RetryMaxDelay: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client.Bucket("bucket")
}

// TestListOfSomethingThatIsNotAListingFails: a 200 whose body is not a
// ListBucketResult used to decode into an empty listing, so the folder
// looked empty. A caller that acts on "empty" (a full refresh that drops
// a table, a source that reports no backlog) would then act on a lie.
func TestListOfSomethingThatIsNotAListingFails(t *testing.T) {
	bucket := oddServer(t, http.StatusOK, `<?xml version="1.0"?><Error><Code>AccessDenied</Code></Error>`)
	objects := 0
	var got error
	for _, err := range bucket.List(t.Context(), "") {
		objects++
		got = err
	}
	if got == nil {
		t.Fatalf("List of a reply that is not a listing yielded %d objects and no error: an empty folder is not the truth", objects)
	}
}

// TestListOfAPrefixNoKeyCanHaveSendsNothing: no valid key starts with "../"
// or "a//", so the listing is empty, and it is empty without a request.
// MinIO answers 400 to a prefix with a ".." segment, which made an empty
// listing an error.
func TestListOfAPrefixNoKeyCanHaveSendsNothing(t *testing.T) {
	bucket := oddServer(t, http.StatusBadRequest, `<?xml version="1.0"?><Error><Code>XMinioInvalidResourceName</Code></Error>`)
	for _, prefix := range []string{"../", "a/../", "./", "/a", "a//", "a\\b", "a\x00"} {
		for info, err := range bucket.List(t.Context(), prefix) {
			t.Errorf("List(%q) yielded %+v, %v; want nothing", prefix, info, err)
		}
	}
	for _, prefix := range []string{"a/.", "a/..b", ".hidden"} {
		requested := false
		for _, err := range bucket.List(t.Context(), prefix) {
			requested = err != nil
		}
		if !requested {
			t.Errorf("List(%q) sent no request, but a valid key can start with it", prefix)
		}
	}
}
