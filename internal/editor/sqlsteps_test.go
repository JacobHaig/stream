package editor

import (
	"strings"
	"testing"
)

// roundTrips reads SQL into a document and checks both directions of the
// round trip: saving the document without a change gives the same bytes,
// and the SQL the document writes on its own, with no text to keep, reads
// back as the same steps.
func roundTrips(t *testing.T, sql string) *Document {
	t.Helper()
	document, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	saved, err := document.Generate(Compact, nil)
	if err != nil || saved.Text() != sql {
		t.Fatalf("%s: saved without a change as %q, %v", sql, saved.Text(), err)
	}
	written := fresh(document)
	generated, err := written.Generate(Compact, nil)
	if err != nil {
		t.Fatalf("%s: the document alone does not write SQL: %v", sql, err)
	}
	again, err := FromSQL("shop", generated.Text())
	if err != nil || !again.original.sameSteps(document.original) {
		t.Fatalf("%s: the document alone writes\n%s\nwhich reads back as other steps: %v", sql, generated.Text(), err)
	}
	return document
}

// fresh is a copy of a document with no SQL text to keep.
func fresh(document *Document) *Document {
	copied := &Document{SchemaVersion: document.SchemaVersion, Pipeline: document.Pipeline, Edges: document.Edges}
	for _, node := range document.Nodes {
		fields := map[string]string{}
		for name, value := range node.Fields {
			fields[name] = value
		}
		copied.Nodes = append(copied.Nodes, &Node{NodeID: node.NodeID, Kind: node.Kind, Position: node.Position, Fields: fields})
	}
	return copied
}

// kindsOf lists the kinds of a document's steps, in the order they were read.
func kindsOf(document *Document) string {
	kinds := make([]string, len(document.Nodes))
	for index, node := range document.Nodes {
		kinds[index] = node.Kind
	}
	return strings.Join(kinds, " ")
}

// stepOf returns the only step of a kind.
func stepOf(t *testing.T, document *Document, kind string) *Node {
	t.Helper()
	var found *Node
	for _, node := range document.Nodes {
		if node.Kind == kind {
			if found != nil {
				t.Fatalf("two %s steps: %s", kind, kindsOf(document))
			}
			found = node
		}
	}
	if found == nil {
		t.Fatalf("no %s step: %s", kind, kindsOf(document))
	}
	return found
}
