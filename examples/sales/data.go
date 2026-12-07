package sales

import (
	"context"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // lets storage.Open open s3:// URLs
)

// File is one input file: its name inside the landing area, and its text.
type File struct {
	Name    string
	Content string
}

// FirstBatch is the first set of input files.
//
// The orders:
//
//   - Orders 101 and 103 are from customer 1 (Ada), order 102 from customer 2.
//   - Order 104 is from customer 9, who does not exist.
//   - Order 105 has a negative amount: the orders table drops it.
//
// The customer changes:
//
//   - Ada (1), Bo (2), Cy (3) and Di (4) are created.
//   - Bo moves from region "us" (seq 1) to "apac" (seq 2) and back to "us"
//     (seq 3). The seq 2 event arrives last: it is out of order. The
//     customers table ignores it, because seq 3 is newer. The history table
//     puts it in its place, between seq 1 and seq 3.
//   - Di is deleted (seq 2).
var FirstBatch = []File{
	{
		Name: "orders/batch-1.jsonl",
		Content: `{"id":101,"customer_id":1,"amount":120}
{"id":102,"customer_id":2,"amount":80}
{"id":103,"customer_id":1,"amount":30}
{"id":104,"customer_id":9,"amount":50}
{"id":105,"customer_id":2,"amount":-10}
`,
	},
	{
		Name: "customers/batch-1.csv",
		Content: `id,name,region,seq,op
1,Ada,eu,2,upsert
2,Bo,us,1,upsert
3,Cy,apac,1,upsert
4,Di,eu,1,upsert
2,Bo,us,3,upsert
2,Bo,apac,2,upsert
4,Di,eu,2,delete
`,
	},
}

// SecondBatch is the set of files that arrives later.
//
// The orders:
//
//   - Order 106 is the first order of customer 3 (Cy).
//   - Order 107 has amount 0: the orders table drops it.
//
// The customer changes:
//
//   - A late event for Ada with seq 1. The customers table already has seq 2
//     for Ada, so it ignores this event. The history table adds it as Ada's
//     first version.
//   - Cy moves from "apac" to "us" (seq 2).
//   - Eve (5) is created. She has no orders.
var SecondBatch = []File{
	{
		Name: "orders/batch-2.jsonl",
		Content: `{"id":106,"customer_id":3,"amount":150}
{"id":107,"customer_id":2,"amount":0}
`,
	},
	{
		Name: "customers/batch-2.csv",
		Content: `id,name,region,seq,op
1,Ada,us,1,upsert
3,Cy,us,2,upsert
5,Eve,apac,1,upsert
`,
	},
}

// WriteFiles writes files into the landing area at landingURL. Each file is
// written in one step (atomically), so a pipeline never sees half a file.
func WriteFiles(ctx context.Context, landingURL string, files []File) error {
	landing, err := storage.Open(ctx, landingURL)
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := landing.Put(ctx, f.Name, strings.NewReader(f.Content)); err != nil {
			return fmt.Errorf("write %s: %w", f.Name, err)
		}
	}
	return nil
}
