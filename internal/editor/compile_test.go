package editor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

func TestCompileDraftMatchesSavedProject(t *testing.T) {
	root := filepath.Dir(landing(t))
	document := demo("landing/")
	options := Options{Root: root, Storage: filepath.Join(root, "tables"), Defaults: sqlproject.Defaults{SchemaEvolution: "rescue", RefreshPolicy: plan.RefreshRecompute}}
	draft, err := CompileDraft(t.Context(), document, options)
	if err != nil {
		t.Fatal(err)
	}
	const name = "gold_by_country"
	if len(draft.Tables()) != 1 || draft.Table(name) == nil {
		t.Fatalf("expected only the saved output %s, got %v", name, draft.Tables())
	}
	if result := Validate(t.Context(), document, options); len(result.Problems) != 0 {
		t.Fatal(result.Problems)
	}
	if _, err := PreviewNode(t.Context(), document, "n_sink", options, DefaultPreviewBudget); err != nil {
		t.Fatal(err)
	}
	saved, err := (Project{Root: root}).Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	// The CLI changes directory before compiling the loaded project.
	t.Chdir(root)
	project, err := sqlproject.Load(sqlproject.Options{Root: root, Storage: options.Storage}, []sqlproject.Spec{{Name: document.Pipeline, Files: []string{saved.Path}, Defaults: options.Defaults}})
	if err != nil {
		t.Fatal(err)
	}
	logical, err := project.Pipelines[0].Plan()
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(t.Context(), logical)
	if err != nil {
		t.Fatal(err)
	}
	got, want := draft.Table(name), program.Table(name)
	if got.Fingerprint != want.Fingerprint || got.Location != want.Location || got.Properties[plan.RefreshPolicyProperty] != string(plan.RefreshRecompute) {
		t.Fatalf("draft %+v differs from saved table %+v", got, want)
	}
}

func TestCompileDraftUsesConfiguredOpener(t *testing.T) {
	folder := landing(t)
	ctx := storage.WithOpener(t.Context(), func(ctx context.Context, location string) (storage.Bucket, error) {
		if location != "s3://orders/day" {
			return nil, errors.New("unexpected source " + location)
		}
		return storage.Open(ctx, folder)
	})
	if _, err := CompileDraft(ctx, demo("s3://orders/day"), Options{Root: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
}

func TestCompileDraftRejectsInvalidDocuments(t *testing.T) {
	root := t.TempDir()
	for label, edit := range map[string]func(*Document){
		"no sink":        func(doc *Document) { doc.Nodes = doc.Nodes[:4]; doc.Edges = doc.Edges[:3] },
		"unnamed sink":   func(doc *Document) { doc.Lookup("n_sink").Fields["name"] = "" },
		"bad name":       func(doc *Document) { doc.Pipeline = "../test" },
		"nil step":       func(doc *Document) { doc.Nodes[0] = nil },
		"duplicate":      func(doc *Document) { doc.Nodes = append(doc.Nodes, doc.Nodes[0]) },
		"missing step":   func(doc *Document) { doc.Edges[0].FromNode = "unknown" },
		"cycle":          func(doc *Document) { doc.Edges[0].FromNode = "n_with" },
		"unconnected":    func(doc *Document) { doc.Edges = nil },
		"missing source": func(doc *Document) {},
	} {
		t.Run(label, func(t *testing.T) {
			doc := demo("missing")
			edit(doc)
			if program, err := CompileDraft(t.Context(), doc, Options{Root: root}); err == nil || program != nil {
				t.Fatalf("program %v, error %v", program, err)
			}
		})
	}
	if _, err := os.Stat(filepath.Join(root, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("draft created its source directory: %v", err)
	}
}
