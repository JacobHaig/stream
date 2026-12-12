package s3_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// S3 honours start-after on the first request of a listing only. Once a
// continuation token is in play the token says where the page begins, and a
// client that kept sending start-after as well would be asking for two
// starts at once. A small page size makes every listing here paginate, so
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
