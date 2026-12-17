package editor

import "testing"

func TestDocumentRejectsUnrepresentedChanges(t *testing.T) {
	folder := landing(t)
	for label, edit := range map[string]func(*Document){
		"version": func(doc *Document) { doc.SchemaVersion++ },
		"field":   func(doc *Document) { doc.Nodes[0].Fields["skipMode"] = "file" },
		"format":  func(doc *Document) { doc.Nodes[0].Fields["format"] = "parquet" },
		"number":  func(doc *Document) { doc.Nodes[0].Fields["max_files"] = "5, skipMode => 'file'" },
		"clause":  func(doc *Document) { doc.Nodes[1].Fields["condition"] = "true LIMIT 1" },
		"statement": func(doc *Document) {
			doc.Nodes[1].Fields["condition"] = "true; CREATE STREAMING TABLE extra AS SELECT * FROM read_files('x')"
		},
		"columns":   func(doc *Document) { doc.Nodes[3].Fields["keys"] = "*, country" },
		"alias":     func(doc *Document) { doc.Nodes[2].Fields["expression"] = "amount, 1" },
		"port":      func(doc *Document) { doc.Edges[0].FromPort = "bad" },
		"input":     func(doc *Document) { doc.Edges[0].ToPort = "bad" },
		"duplicate": func(doc *Document) { doc.Edges = append(doc.Edges, doc.Edges[0]) },
		"id":        func(doc *Document) { doc.Nodes[0].NodeID = "one;two" },
	} {
		t.Run(label, func(t *testing.T) {
			document := demo(folder)
			edit(document)
			if result := Validate(t.Context(), document, Options{}); len(result.Problems) == 0 {
				t.Fatal("no problem")
			}
			if _, err := document.Generate(Compact, nil); err == nil {
				t.Fatal("generated SQL")
			}
			if _, err := (Project{Root: t.TempDir()}).Save(document, ""); err == nil {
				t.Fatal("saved SQL")
			}
		})
	}
}

func TestPreviewPreservesSourceLimits(t *testing.T) {
	doc := demo(landing(t))
	source := doc.Lookup("n_read")
	source.Fields["max_files"] = "1"
	if got := doc.bounded(DefaultPreviewBudget).Lookup("n_read").Field("max_files"); got != "1" {
		t.Fatalf("limit became %s", got)
	}
	source.Fields["max_files"] = "bad"
	if _, err := PreviewNode(t.Context(), doc, "n_sink", Options{}, DefaultPreviewBudget); err == nil {
		t.Fatal("preview masked invalid file limit")
	}
}
