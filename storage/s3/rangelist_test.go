package s3_test

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// S3 takes start-after from the first request of a listing only. Once a
// continuation token is in play the token says where the page begins. A small page size makes every listing here paginate, so
// the second page is what the test is really about.
func TestBucketListFromPaginates(t *testing.T) {
	const keys = 25
	server := s3test.NewServer(t, s3test.WithPageSize(4))
	bucket := server.Bucket(t, "lake")
	for i := range keys {
		if err := bucket.Put(t.Context(), fmt.Sprintf("part-%02d", i), strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	list := func(after string) []string {
		var out []string
		for info, err := range storage.ListFrom(t.Context(), bucket, "", after) {
			if err != nil {
				t.Fatalf("ListFrom(%q): %v", after, err)
			}
			out = append(out, info.Key)
		}
		return out
	}
	whole := list("")
	if len(whole) != keys {
		t.Fatalf("a full listing found %d keys, want %d", len(whole), keys)
	}
	cases := []struct {
		after string
		want  []string
	}{
		{"", whole},
		{"part-00", whole[1:]},
		{"part-09", whole[10:]}, // the boundary falls inside a page
		{"part-19", whole[20:]}, // and past several pages
		{"part-0", whole},       // not a key: below every key that starts with it
		{"part-24", nil},        // the last key
		{"zzz", nil},
	}
	for _, testCase := range cases {
		got := list(testCase.after)
		if strings.Join(got, ",") != strings.Join(testCase.want, ",") {
			t.Errorf("ListFrom(%q):\n got %q\nwant %q", testCase.after, got, testCase.want)
		}
	}
	// The whole point is that the skipped keys never cross the network: a
	// listing that starts near the end must cost fewer requests than one
	// that starts at the beginning.
	before := server.Requests()
	list("")
	wholeRequests := server.Requests() - before
	before = server.Requests()
	list("part-19")
	rangedRequests := server.Requests() - before
	if rangedRequests >= wholeRequests {
		t.Errorf("listing from part-19 took %d requests and the whole listing %d: start-after was not sent",
			rangedRequests, wholeRequests)
	}
}

// partsBucket is a bucket of ten keys, part-0 to part-9, on a server that
// lists three a page.
func partsBucket(t *testing.T, opts ...s3test.Option) (*s3test.Server, storage.Bucket) {
	t.Helper()
	server := s3test.NewServer(t, append(opts, s3test.WithPageSize(3))...)
	bucket := server.Bucket(t, "lake")
	for i := range 10 {
		if err := bucket.Put(t.Context(), fmt.Sprintf("part-%d", i), strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	return server, bucket
}

// TestBucketListFromAStoreThatIgnoresStartAfter: a caller that asked to
// start after a key has dealt with the keys below it. It must not be given
// them because the store did not understand the question.
func TestBucketListFromAStoreThatIgnoresStartAfter(t *testing.T) {
	_, bucket := partsBucket(t, s3test.WithoutStartAfter())
	var keys []string
	for info, err := range storage.ListFrom(t.Context(), bucket, "", "part-6") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	if got := strings.Join(keys, ","); got != "part-7,part-8,part-9" {
		t.Errorf("listed %s, want the three keys after part-6", got)
	}
}

// TestBucketListFromRetriesAPage fails a page in the middle of a ranged
// listing. A failure that passes must not lose or repeat a key, and one
// that does not must end the listing with an error: a listing that just
// stopped would read as a folder with nothing more in it.
func TestBucketListFromRetriesAPage(t *testing.T) {
	for _, testCase := range []struct {
		name   string
		faults int
		want   string
		fails  bool
	}{
		{"a page that fails twice", 2, "part-2,part-3,part-4,part-5,part-6,part-7,part-8,part-9", false},
		{"a page that keeps failing", 100, "part-2,part-3,part-4", true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			server, bucket := partsBucket(t)
			var keys []string
			var failed error
			for info, err := range storage.ListFrom(t.Context(), bucket, "", "part-1") {
				if err != nil {
					failed = err
					continue
				}
				keys = append(keys, info.Key)
				if len(keys) == 1 { // the first page is here, the second is not
					server.InjectFault(s3test.Fault{Method: http.MethodGet, Status: http.StatusServiceUnavailable, Times: testCase.faults})
				}
			}
			if got := strings.Join(keys, ","); got != testCase.want {
				t.Errorf("listed %s, want %s", got, testCase.want)
			}
			if (failed != nil) != testCase.fails {
				t.Errorf("the listing ended with %v", failed)
			}
		})
	}
}
