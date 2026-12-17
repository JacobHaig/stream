package editor

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/adls/adlstest"
)

func TestADLSPreview(t *testing.T) {
	account := adlstest.NewServer(t)
	account.SetEnv(t)
	ctx := storage.WithOpener(t.Context(), account.Opener())
	if err := account.Files("landing").Put(ctx, "orders/one.json", strings.NewReader(`{"amount":17}`)); err != nil {
		t.Fatal(err)
	}
	location := account.URL("landing", "orders/")
	doc, err := FromSQL("shop", "CREATE STREAMING TABLE orders AS SELECT * FROM read_files('"+location+"',format => 'json');")
	if err != nil {
		t.Fatal(err)
	}
	report, err := PreviewNode(ctx, doc, doc.Nodes[0].NodeID, Options{}, PreviewBudget{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Step(report.Focus).RowsOut != 1 {
		t.Fatalf("preview: %+v", report)
	}
	bucket, err := storage.OpenReadOnly(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := storage.OpenRange(ctx, bucket, "one.json", 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	requests := account.Requests()
	if got := requests[len(requests)-1].Header.Get("Range"); got != "bytes=1-3" {
		t.Fatalf("range: %q", got)
	}
	if _, err := storage.OpenDefault(ctx, location+"%zz?sig=secret"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("invalid URL must not reveal credentials")
	}
}
