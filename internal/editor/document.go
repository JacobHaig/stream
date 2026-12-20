// Package editor is the workspace editor's model: the pipeline document a
// canvas edits, the registry of node kinds that generates its forms, the
// SQL both directions of the round trip go through, and the validation
// that compiles the document with the real planner.
//
// The design is plans/development/2026-12-11-workspace-editor.md. This
// package holds the slice of it that the dashboard's Editor page needs:
// §2 (the document), §5 (typed columns per node), §6 (the error model),
// §7 (the node registry) and §8 (preview on a sample).
//
// Nothing here draws anything and nothing here speaks HTTP; package server
// serves it and server/internal/ui/js/editor draws it.
package editor

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// DocumentVersion is the document format. It is bumped only on a change
// that an older reader cannot make sense of.
const DocumentVersion = 1

// Document is one pipeline as the canvas holds it: nodes with a kind and a
// flat map of fields, and edges that name ports.
type Document struct {
	original      *sourceFile
	SchemaVersion int     `json:"schema_version"`
	Pipeline      string  `json:"pipeline"`
	Nodes         []*Node `json:"nodes"`
	Edges         []Edge  `json:"edges"`
}

// Node is one step. Fields are text whatever the field's type is, because
// that is what the user typed and what the error spans are measured in.
type Node struct {
	NodeID   string            `json:"id"`
	Kind     string            `json:"kind"`
	Position Position          `json:"position"`
	Fields   map[string]string `json:"fields"`
	Comment  string            `json:"comment,omitempty"`
}

// Position is where a node sits on the canvas, in document coordinates.
type Position struct {
	Left float64 `json:"x"`
	Top  float64 `json:"y"`
}

// Edge connects one node's output port to another node's input port.
type Edge struct {
	FromNode string `json:"from"`
	FromPort string `json:"from_port"`
	ToNode   string `json:"to"`
	ToPort   string `json:"to_port"`
}

// NewNodeID returns a fresh node nodeID: "n_" and six hex characters, assigned
// once when a node first appears and never changed afterwards (§2.2).
func NewNodeID() string {
	var bytes [3]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		panic("editor: no randomness for a node nodeID: " + err.Error())
	}
	return "n_" + hex.EncodeToString(bytes[:])
}

// Field trims SQL fragments, preserving whitespace in literal values and names.
func (node *Node) Field(name string) string {
	switch name {
	case "name", "folder", "comment", "location", "csv":
		return node.Fields[name]
	}
	return strings.TrimSpace(node.Fields[name])
}

// alias is the name a join gives one of its inputs, or "" when the join
// uses the name of the table it reads. A join saved before a side could be
// left without a name has no such field, and named its inputs left_rows
// and right_rows.
func (node *Node) alias(field string) string {
	if _, set := node.Fields[field]; !set {
		return strings.TrimSuffix(field, "_alias") + "_rows"
	}
	return node.Field(field)
}

// Lookup returns the node with this nodeID, or nil.
func (document *Document) Lookup(nodeID string) *Node {
	for _, node := range document.Nodes {
		if node.NodeID == nodeID {
			return node
		}
	}
	return nil
}

// inputsOf returns, per node nodeID and in port order, the nodeID of the node
// wired to each input port. A port with nothing wired to it is "".
func (document *Document) inputsOf() map[string][]string {
	wired := map[string][]string{}
	for _, node := range document.Nodes {
		kind, known := Kinds[node.Kind]
		if !known {
			continue
		}
		wired[node.NodeID] = make([]string, len(kind.Inputs))
	}
	for _, edge := range document.Edges {
		ports, known := wired[edge.ToNode]
		if !known {
			continue
		}
		target := document.Lookup(edge.ToNode)
		if target == nil {
			continue
		}
		for index, port := range Kinds[target.Kind].Inputs {
			if port.Name == edge.ToPort {
				ports[index] = edge.FromNode
			}
		}
	}
	return wired
}

// consumers returns, per node nodeID, the ids of the nodes that read it.
func (document *Document) consumers() map[string][]string {
	downstream := map[string][]string{}
	for _, edge := range document.Edges {
		downstream[edge.FromNode] = append(downstream[edge.FromNode], edge.ToNode)
	}
	return downstream
}

// Order returns the node ids in topological order: every node after the
// nodes it reads. It returns an error naming the nodes in a cycle when
// there is one, because a cycle is a document error the canvas must show
// rather than a compile error the user cannot place.
func (document *Document) Order() ([]string, error) {
	order, cycle := document.orderAndCycles()
	if len(cycle) > 0 {
		return nil, fmt.Errorf("these steps feed each other in a circle: %s", strings.Join(cycle, ", "))
	}
	return order, nil
}

// Keep a postorder even on a cycle. Validation can then drop the cycle
// and its dependents without hiding independent branches.
func (document *Document) orderAndCycles() ([]string, []string) {
	wired := document.inputsOf()
	done := map[string]bool{}
	active := map[string]int{}
	var path, order, cycle []string
	var visit func(string)
	visit = func(nodeID string) {
		if start, ok := active[nodeID]; ok {
			cycle = append(cycle, path[start:]...)
			return
		}
		if done[nodeID] {
			return
		}
		active[nodeID] = len(path)
		path = append(path, nodeID)
		for _, input := range wired[nodeID] {
			if input != "" {
				visit(input)
			}
		}
		path = path[:len(path)-1]
		delete(active, nodeID)
		done[nodeID] = true
		order = append(order, nodeID)
	}
	ids := make([]string, 0, len(document.Nodes))
	for _, node := range document.Nodes {
		ids = append(ids, node.NodeID)
	}
	sort.Strings(ids)
	for _, nodeID := range ids {
		visit(nodeID)
	}
	return order, cycle
}

// retracting reports, per node nodeID, whether the rows it produces can be
// taken back later. It is the same rule the planner applies, so that the
// validation pipeline (which gives every node its own table) picks a table
// kind the planner accepts: a step that retracts must be a materialized
// view, and a step that does not may stay a streaming table.
func (document *Document) retracting(order []string) map[string]bool {
	retracts := map[string]bool{}
	wired := document.inputsOf()
	for _, nodeID := range order {
		node := document.Lookup(nodeID)
		if node == nil {
			continue
		}
		own := Kinds[node.Kind].Retracts
		// The editor cannot tell whether SQL a person wrote takes rows
		// back. It takes the kind of the outputs the query feeds: a
		// streaming table needs rows that are only added.
		if node.Kind == "sql" {
			own = !document.feedsStreamingTable(nodeID)
		}
		for _, upstream := range wired[nodeID] {
			if upstream != "" && retracts[upstream] {
				own = true
			}
		}
		retracts[nodeID] = own
	}
	return retracts
}

// feedsStreamingTable reports whether a streaming table reads a step's
// rows, directly or through other steps.
func (document *Document) feedsStreamingTable(nodeID string) bool {
	downstream := document.consumers()
	seen := map[string]bool{}
	pending := []string{nodeID}
	for len(pending) > 0 {
		here := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		for _, next := range downstream[here] {
			if seen[next] {
				continue
			}
			seen[next] = true
			if node := document.Lookup(next); node != nil && node.Kind == "streaming_table" {
				return true
			}
			pending = append(pending, next)
		}
	}
	return false
}

// Sinks returns the ids of the nodes that write a table, in document
// order.
func (document *Document) Sinks() []string {
	var sinks []string
	for _, node := range document.Nodes {
		if kind, known := Kinds[node.Kind]; known && kind.Group == GroupSink {
			sinks = append(sinks, node.NodeID)
		}
	}
	return sinks
}
