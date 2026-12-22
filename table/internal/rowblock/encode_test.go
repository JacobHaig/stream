package rowblock

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"
)

func TestTextCoding(t *testing.T) {
	var encoder Encoder
	// All distinct at the start, then repeated in reverse. The last
	// dictionary position needs a second byte.
	const distinct = 129
	var values []string
	want := binary.AppendUvarint([]byte{textDict}, distinct)
	for index := range distinct {
		value := "value-" + strconv.Itoa(index)
		values = append(values, value)
		want = append(want, byte(len(value)))
		want = append(want, value...)
	}
	for index := range distinct {
		values = append(values, values[distinct-1-index])
		want = binary.AppendUvarint(want, uint64(index))
	}
	for index := range distinct {
		want = binary.AppendUvarint(want, uint64(distinct-1-index))
	}
	if got := encoder.appendTexts(nil, values); !bytes.Equal(got, want) {
		t.Fatal("dictionary entries or indices differ from first occurrence order")
	}
	// Each coding costs six bytes plus the mode. Plain wins a tie.
	want = []byte{textPlain, 2, 'a', 'b', 2, 'a', 'b'}
	if got := encoder.appendTexts(nil, []string{"ab", "ab"}); !bytes.Equal(got, want) {
		t.Fatalf("tie gave %x, want %x", got, want)
	}
}
