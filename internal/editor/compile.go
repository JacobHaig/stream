package editor

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// Options describe the project in which a draft would run.
type Options struct {
	Root     string // Base folder for relative source paths.
	Storage  string // Table location, part of the table's identity.
	Defaults sqlproject.Defaults
}

// Resolve paths only when opening a source. Rewriting the SQL to use
// absolute paths would change the fingerprints stored in checkpoints.
func (options Options) readContext(ctx context.Context) context.Context {
	open := storage.OpenerFrom(ctx)
	return storage.WithOpener(ctx, func(ctx context.Context, location string) (storage.Bucket, error) {
		if options.Root != "" && location != "" && !filepath.IsAbs(location) && !strings.Contains(location, "://") {
			location = filepath.Join(options.Root, location)
		}
		return storage.OpenReadOnly(storage.WithOpener(ctx, open), location)
	})
}

func (options Options) plan(name string, generated *SQL) (*plan.Pipeline, error) {
	reads, err := options.Defaults.ReadOptions()
	if err != nil {
		return nil, err
	}
	pipeline := stream.NewPipeline(name, stream.Storage(options.Storage), stream.DefaultReadOptions(reads...))
	for _, file := range generated.Files {
		pipeline.SQLFile(file.Name, file.Text)
	}
	return (&sqlproject.Pipeline{P: pipeline, Defaults: options.Defaults}).Plan()
}

// CompileDraft compiles the single SQL file Save would write. Only sinks
// become tables, so a checkpoint comparison uses their real definitions.
func CompileDraft(ctx context.Context, document *Document, options Options) (*plan.Program, error) {
	if err := document.checkGraph(); err != nil {
		return nil, err
	}
	if !ValidPipelineName(document.Pipeline) {
		return nil, fmt.Errorf("invalid pipeline name %q", document.Pipeline)
	}
	generated, err := document.Generate(Compact, nil)
	if err != nil {
		return nil, err
	}
	if len(generated.Tables) == 0 {
		return nil, errors.New("add an output table or materialized view to the pipeline")
	}
	logical, err := options.plan(document.Pipeline, generated)
	if err != nil {
		return nil, err
	}
	return plan.Compile(options.readContext(ctx), logical)
}

// Check references before traversing a graph supplied by the browser or a layout file.
func (document *Document) checkGraph() error {
	if err := document.checkIDs(); err != nil {
		return err
	}
	for _, node := range document.Nodes {
		if Kinds[node.Kind] == nil {
			return &DocumentError{Node: node.NodeID, Message: fmt.Sprintf("unknown step kind %q", node.Kind)}
		}
	}
	if problems := document.edgeErrors(); len(problems) > 0 {
		return problems[0]
	}
	return nil
}

func (document *Document) checkIDs() error {
	if document == nil {
		return errors.New("missing pipeline document")
	}
	if document.SchemaVersion != DocumentVersion {
		return fmt.Errorf("unsupported editor document version %d", document.SchemaVersion)
	}
	seen := make(map[string]bool)
	for _, node := range document.Nodes {
		if node == nil || !plainIdentifier.MatchString(node.NodeID) || seen[strings.ToLower(node.NodeID)] {
			return errors.New("each step needs a unique ID")
		}
		seen[strings.ToLower(node.NodeID)] = true
	}
	return nil
}

func (document *Document) edgeErrors() []*DocumentError {
	var problems []*DocumentError
	type input struct{ node, port string }
	connected := map[input]bool{}
	for _, edge := range document.Edges {
		from, target := document.Lookup(edge.FromNode), document.Lookup(edge.ToNode)
		if from == nil || target == nil {
			nodeID := edge.ToNode
			if target == nil {
				nodeID = edge.FromNode
			}
			problems = append(problems, &DocumentError{Node: nodeID, Message: "a connection refers to a missing step"})
			continue
		}
		if Kinds[from.Kind] == nil || Kinds[target.Kind] == nil {
			continue
		}
		if !slices.ContainsFunc(Kinds[from.Kind].Outputs, func(port Port) bool { return port.Name == edge.FromPort }) {
			problems = append(problems, &DocumentError{Node: from.NodeID, Message: fmt.Sprintf("unknown output %q", edge.FromPort)})
		}
		if !slices.ContainsFunc(Kinds[target.Kind].Inputs, func(port Port) bool { return port.Name == edge.ToPort }) {
			problems = append(problems, &DocumentError{Node: target.NodeID, Message: fmt.Sprintf("unknown input %q", edge.ToPort)})
		}
		key := input{edge.ToNode, edge.ToPort}
		if connected[key] {
			problems = append(problems, &DocumentError{Node: target.NodeID, Message: "multiple connections to " + edge.ToPort})
		}
		connected[key] = true
	}
	return problems
}
