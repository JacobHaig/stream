package files_test

import (
	"fmt"
	"testing"

	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

const measureRows = 20 // rows per file in the measure tests

// twoEpochs reads two epochs of two files each from the in-memory folder
// named by name, and returns the bytes of file content it delivered.
func twoEpochs(t *testing.T, name string) int64 {
	t.Helper()
	url := "mem://" + name
	b, err := storage.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	var bytes int64
	write := func(key string, from int) {
		s := ""
		for i := range measureRows {
			s += fmt.Sprintf("{\"id\":%d,\"page\":\"p%d\"}\n", from+i, i)
		}
		put(t, b, key, s)
		bytes += int64(len(s))
	}
	write("a.jsonl", 0)
	write("b.jsonl", 100)
	src := files.Rows(name, url, files.JSON)
	o1, b1 := epoch(t, src, nil)
	write("c.jsonl", 200)
	write("d.jsonl", 300)
	_, b2 := epoch(t, src, o1)
	if got := len(b1.Rows) + len(b2.Rows); got != 4*measureRows {
		t.Fatalf("read %d rows, want %d", got, 4*measureRows)
	}
	return bytes
}

// Measuring is off until MeasureInto turns it on: a Timings nobody
// handed to the package stays at zero while files are read.
func TestTimingsOffByDefault(t *testing.T) {
	var tm files.Timings
	twoEpochs(t, "measure-off")
	listD, listN, _ := tm.List()
	fetchD, fetchN, _ := tm.Fetch()
	decD, decN, _ := tm.Decode()
	offD, offN, _ := tm.Offset()
	if listD|fetchD|decD|offD != 0 || listN|fetchN|decN|offN != 0 {
		t.Errorf("with measuring off: list %v/%d, fetch %v/%d, decode %v/%d, offset %v/%d; want all zero",
			listD, listN, fetchD, fetchN, decD, decN, offD, offN)
	}
}

// With measuring on, the totals describe the work the source really did:
// every file was fetched once and decoded at least once, the fetched bytes
// are the bytes of the files, and the offset was encoded and decoded.
func TestTimingsSplit(t *testing.T) {
	var tm files.Timings
	files.MeasureInto(&tm)
	defer files.MeasureInto(nil)

	bytes := twoEpochs(t, "measure-on")

	// The initial schema sample reads the first files once more, so the
	// counts are "at least", never "exactly".
	// Only the counts and the bytes are checked. Four small files are read
	// in far less than one tick of the clock, so every duration here may
	// honestly be zero (see Timings).
	_, listCalls, listEntries := tm.List()
	if listCalls < 2 || listEntries < 2+4 {
		t.Errorf("list: %d calls, %d entries; want at least 2 calls over at least 6 entries", listCalls, listEntries)
	}
	_, fetchCalls, fetchBytes := tm.Fetch()
	if fetchCalls < 4 || fetchBytes < bytes {
		t.Errorf("fetch: %d calls, %d bytes; want at least 4 calls and %d bytes", fetchCalls, fetchBytes, bytes)
	}
	_, decCalls, decBytes := tm.Decode()
	if decCalls < 4 || decBytes < bytes {
		t.Errorf("decode: %d calls, %d bytes; want at least 4 calls and %d bytes", decCalls, decBytes, bytes)
	}
	_, offCalls, offBytes := tm.Offset()
	if offCalls < 2 || offBytes <= 0 {
		t.Errorf("offset: %d calls over %d bytes; want at least 2 calls over some bytes", offCalls, offBytes)
	}
	// Reset clears the totals, so a harness can measure one shape at a
	// time with one Timings.
	tm.Reset()
	if _, n, _ := tm.Fetch(); n != 0 {
		t.Errorf("after Reset, fetch still counts %d calls", n)
	}
}
