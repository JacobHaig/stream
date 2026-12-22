package adls_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/adls/adlstest"
)

func blobBucket(t *testing.T, intercept func(http.ResponseWriter, *http.Request) bool) storage.Bucket {
	t.Helper()
	server := adlstest.NewServer(t)
	server.Intercept = intercept
	t.Setenv(sasVariable, adlstest.SAS)
	t.Setenv("STREAM_ADLS_BLOB_WRITES_SIMULATED", "1")
	bucket, err := server.Opener()(t.Context(), server.URL(container, ""))
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

func TestBlobClaimAfterLostResponse(t *testing.T) {
	var attempts atomic.Int32
	bucket := blobBucket(t, func(writer http.ResponseWriter, req *http.Request) bool {
		body, err := io.ReadAll(req.Body)
		if err != nil || string(body) != "commit" || req.Method != "PUT" || req.Host != "simulated.blob.core.windows.net" ||
			req.Header.Get("If-None-Match") != "*" || req.Header.Get("x-ms-blob-type") != "BlockBlob" {
			t.Errorf("unexpected blob claim: %s %s %q (%v)", req.Method, req.Host, body, err)
		}
		switch attempts.Add(1) {
		case 1:
			panic(http.ErrAbortHandler)
		case 2:
			adlstest.Fail(writer, 412, "ConditionNotMet")
		case 3:
			adlstest.Fail(writer, 409, "BlobAlreadyExists")
		default:
			adlstest.Fail(writer, 412, "LeaseIdMissing")
		}
		return true
	})
	for _, exists := range []bool{true, true, false} {
		err := bucket.PutIfAbsent(t.Context(), "entry", strings.NewReader("commit"))
		if err == nil || errors.Is(err, storage.ErrExists) != exists {
			t.Fatalf("claim: %v, want ErrExists=%v", err, exists)
		}
	}
}

func TestBlobListing(t *testing.T) {
	for _, problem := range []string{"", "missing marker", "repeated marker", "missing blobs"} {
		t.Run("page "+problem, func(t *testing.T) {
			bucket := blobBucket(t, func(writer http.ResponseWriter, req *http.Request) bool {
				marker := req.URL.Query().Get("marker")
				name, next := "z", "more+/="
				if marker != "" {
					if marker != next {
						t.Errorf("marker %q", marker)
					}
					name, next = "a%2Bb", ""
				}
				blobs := `<Blobs><Blob><Name>folder</Name><Properties><ResourceType>directory</ResourceType></Properties></Blob>
 <Blob><Name Encoded="true">` + name + `</Name><Properties><Content-Length>2</Content-Length><Etag>tag</Etag>
 <Last-Modified>Mon, 21 Dec 2026 00:00:00 GMT</Last-Modified></Properties></Blob></Blobs>`
				if problem == "repeated marker" {
					next = "more+/="
				}
				token := "<NextMarker>" + next + "</NextMarker>"
				if problem == "missing marker" {
					token = ""
				}
				if problem == "missing blobs" {
					blobs = ""
				}
				fmt.Fprint(writer, "<EnumerationResults>"+blobs+token+"</EnumerationResults>")
				return true
			})
			keys, err := keysOf(bucket, t.Context(), "")
			if problem != "" {
				if err == nil || len(keys) != 0 {
					t.Fatalf("partial listing: %q, %v", keys, err)
				}
			} else if err != nil || !slices.Equal(keys, []string{"a+b", "z"}) {
				t.Fatalf("listing: %q, %v", keys, err)
			}
		})
	}
}
