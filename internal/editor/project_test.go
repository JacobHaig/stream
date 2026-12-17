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
		"CREATE STREAMING TABLE orders AS SELECT DISTINCT amount FROM read_files('orders')",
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
