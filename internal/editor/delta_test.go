package editor

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestDeltaDraftPreview(t *testing.T) {
	root := t.TempDir()
	folder := filepath.Join(root, "orders")
	logDir := filepath.Join(folder, "_delta_log")
	if err := os.MkdirAll(logDir, 0755); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../../source/delta/testdata/pyarrow.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "rows.parquet"), data, 0644); err != nil {
		t.Fatal(err)
	}
	const schema = `{"type":"struct","fields":[{"name":"label","type":"string","nullable":true,"metadata":{}}]}`
	log := fmt.Sprintf(`{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"orders","format":{"provider":"parquet","options":{}},"schemaString":%q,"partitionColumns":[],"configuration":{}}}
{"add":{"path":"rows.parquet","size":%d,"partitionValues":{},"dataChange":true}}
`, schema, len(data))
	if err := os.WriteFile(filepath.Join(logDir, "00000000000000000000.json"), []byte(log), 0644); err != nil {
		t.Fatal(err)
	}
	doc, err := FromSQL("shop", "CREATE MATERIALIZED VIEW labels AS SELECT * FROM read_delta('orders');")
	if err != nil {
		t.Fatal(err)
	}
	preview, err := PreviewNode(t.Context(), doc, doc.Nodes[0].NodeID, Options{Root: root}, PreviewBudget{Rows: 3})
	if err != nil {
		t.Fatal(err)
	}
	focus := preview.Step(preview.Focus)
	if focus.RowsOut != 3 || !preview.Sources[0].Truncated || fmt.Sprint(focus.Sample.Rows[0].Values) != `["é0"]` {
		t.Fatalf("sample: %+v, sources: %+v", focus.Sample, preview.Sources)
	}
}
