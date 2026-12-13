package spine

import (
	"testing"
	"unsafe"
)

func TestBufEntryStaysSixteenBytes(t *testing.T) {
	if got := unsafe.Sizeof(bufEntry{}); got != 16 {
		t.Fatalf("bufEntry is %d bytes, want 16: the chain link must sit in padding the record already paid for", got)
	}
}
