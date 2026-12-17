package editor

import (
	"errors"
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
