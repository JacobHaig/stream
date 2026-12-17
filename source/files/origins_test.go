package files

import (
	"slices"
	"testing"
)

func TestRecordOriginsAfterRecovery(t *testing.T) {
	for _, test := range []struct {
		name               string
		original, accepted string
		csv                bool
		offsets            []int64
	}{
		{"JSON lines", "bad\r\n \n {}\r\nx\n{}", "\n \n {}\r\n\n{}", false, []int64{7, 14}},
		{"CSV records", "\r\na\r\nbad,row\r\n\"x\r\ny\"\r\n\n \r\nx", "\r\na\r\n\n\"x\r\ny\"\r\n\n \r\nx", true, []int64{14, 23, 26}},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := Origin{Source: "events", File: "day/one", Offset: 1 << 33}
			var want []Origin
			for _, offset := range test.offsets {
				want = append(want, Origin{Source: first.Source, File: first.File, Offset: first.Offset + offset})
			}
			got, err := recordOrigins([]byte(test.original), []byte(test.accepted), test.csv, first, len(want))
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("got %v, %v, want %v", got, err, want)
			}
		})
	}
}
