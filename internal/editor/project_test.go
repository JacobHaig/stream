package editor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestConcurrentEditors(t *testing.T) {
	project := Project{Root: t.TempDir()}
	initial, err := project.Save(demo(landing(t)), "")
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	results := make(chan error, 2)
	first, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for index, document := range []*Document{first, second} {
		document.Nodes[0].Position.Left = 501 + float64(index)
		workers.Go(func() { _, err := project.Save(document, initial.Revision); results <- err })
	}
	workers.Wait()
	left, right := <-results, <-results
	if left != nil {
		left, right = right, left
	}
	if left != nil || !errors.Is(right, ErrChanged) {
		t.Fatalf("concurrent saves: %v and %v", left, right)
	}
}

func TestImportRejectsLossySQL(t *testing.T) {
	for _, statement := range []string{
		"CREATE STREAMING TABLE orders AS SELECT amount FROM read_files('orders', format => 'json') ORDER BY amount",
		"CREATE STREAMING TABLE orders AS SELECT * FROM read_files('orders') LIMIT 3",
		"CREATE STREAMING TABLE orders AS SELECT * FROM read_files('orders', skipMode => 'file')",
		"CREATE STREAMING TABLE orders (CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION QUARANTINE) AS SELECT * FROM read_files('orders')",
	} {
		if _, err := FromSQL("shop", statement); !errors.Is(err, errUnsupportedShape) {
			t.Errorf("%s: expected an unsupported shape, got %v", statement, err)
		}
	}
}

func TestLoadIgnoresMismatchedCanvas(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	sql, err := os.ReadFile(saved.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range document.Nodes {
		if node.Kind == "filter" {
			node.Fields["condition"] = "amount > 909090"
		}
	}
	canvas, err := json.Marshal(layout{SQLHash: hashOf(string(sql)), Document: document})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project.Root, "_editor", "shop.json"), canvas, 0644); err != nil {
		t.Fatal(err)
	}
	loaded, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range loaded.Nodes {
		if node.Kind == "filter" && node.Fields["condition"] == "amount > 909090" {
			t.Fatal("layout changed the SQL filter")
		}
	}
}

func TestDeployRestoresFilesOnRefusal(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	initial, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("swap refused")
	install := func(_ *Document, persist func() (Saved, error)) error {
		if _, err := persist(); err != nil {
			return err
		}
		return refused
	}
	if _, err := project.Deploy(document, "stale", install); !errors.Is(err, ErrChanged) {
		t.Fatalf("identical stale deploy: %v", err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 800"
	for _, canvas := range []bool{true, false} {
		path := filepath.Join(project.Root, "_editor", "shop.json")
		if !canvas {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
		_, base, err := project.Load("shop")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := project.Deploy(document, base, install); !errors.Is(err, refused) {
			t.Fatal(err)
		}
		_, after, err := project.Load("shop")
		if err != nil || after != base {
			t.Fatalf("after refusal: %s, want %s, %v", after, base, err)
		}
		if !canvas {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("layout left: %v", err)
			}
		}
	}
	_, base, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	_, err = project.Deploy(document, base, func(_ *Document, persist func() (Saved, error)) error {
		if err := os.WriteFile(initial.Path, []byte("-- external"), 0644); err != nil {
			return err
		}
		_, err := persist()
		return err
	})
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("external edit: %v", err)
	}
	if body, err := os.ReadFile(initial.Path); err != nil || string(body) != "-- external" {
		t.Fatalf("external edit overwritten: %q %v", body, err)
	}
}

func TestProjectRejectsAliasedLayout(t *testing.T) {
	project := Project{Root: t.TempDir()}
	if err := os.Symlink("shop", filepath.Join(project.Root, "_editor")); err != nil {
		t.Fatal(err)
	}
	if _, err := project.Save(demo(landing(t)), ""); err == nil {
		t.Fatal("saved through symlink")
	}
}

func TestDeployRefusesUnsupportedBase(t *testing.T) {
	project := Project{Root: t.TempDir()}
	const original = "CREATE STREAMING TABLE orders AS SELECT amount FROM read_files('orders', format => 'json') ORDER BY amount"
	if err := os.Mkdir(filepath.Join(project.Root, "shop"), 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(project.Root, "shop", "shop.sql")
	if err := os.WriteFile(path, []byte(original), 0644); err != nil {
		t.Fatal(err)
	}
	_, err := project.Deploy(demo(landing(t)), revision([]byte(original), nil), func(*Document, func() (Saved, error)) error {
		t.Fatal("installer called for SQL the canvas cannot open")
		return nil
	})
	if !errors.Is(err, errUnsupportedShape) {
		t.Fatalf("unsupported SQL: %v", err)
	}
}

func TestEditorRevisionAfterRevert(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	first, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 300"
	second, err := project.Save(document, first.Revision)
	if err != nil {
		t.Fatal(err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 500"
	restored, err := project.Save(document, second.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if restored.SQL != first.SQL || restored.Revision == first.Revision {
		t.Fatal("restoring the SQL reused the original revision")
	}
	for _, base := range []string{second.Revision, restored.Revision} {
		retry, err := project.Save(document, base)
		if err != nil || retry != restored {
			t.Fatalf("retry changed the revision: %+v %v", retry, err)
		}
	}
	_, err = project.Deploy(document, first.Revision, func(*Document, func() (Saved, error)) error {
		t.Fatal("installed an obsolete review")
		return nil
	})
	if !errors.Is(err, ErrChanged) {
		t.Fatal(err)
	}
}
