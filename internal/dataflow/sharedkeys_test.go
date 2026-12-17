package dataflow

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

// A comparable interface can hold a row without having a row's memory layout.
func TestStoredInterfaceKeys(t *testing.T) {
	var store keyStore[any]
	for _, key := range []any{row.Make(row.Int(7)), "seven", nil, row.Row{}} {
		if got := store.add(key); got != key {
			t.Fatalf("stored key %#v, want %#v", got, key)
		}
	}
}
