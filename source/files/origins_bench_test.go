package files

import (
	"context"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

// BenchmarkRowsWithoutOrigins exercises planning and the cached read on
// an ordinary pipeline. Keep storage and schema inference out of the timing.
func BenchmarkRowsWithoutOrigins(b *testing.B) {
	const count = 1024
	data := strings.Repeat("{\"id\":42}\n", count)
	bucket := storage.NewMem()
	if err := bucket.Put(b.Context(), "data.json", strings.NewReader(data)); err != nil {
		b.Fatal(err)
	}
	src := Rows("raw", "mem://landing", JSON, WithSchema(row.MustSchema(row.Column{Name: "id", Kind: row.KindInt})), Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		upto, err := src.Latest(b.Context(), nil)
		if err != nil {
			b.Fatal(err)
		}
		batch, err := src.Read(b.Context(), nil, upto)
		if err != nil || len(batch.Rows) != count {
			b.Fatalf("read %d rows, error %v", len(batch.Rows), err)
		}
	}
}
