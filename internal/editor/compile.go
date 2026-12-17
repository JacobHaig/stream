package editor

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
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
	result := &Result{}
	document.check(result)
	if len(result.Problems) > 0 {
		problem := result.Problems[0]
		return nil, &DocumentError{Node: problem.Node, Field: problem.Field, Message: problem.Message}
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
	if document == nil {
		return errors.New("missing pipeline document")
	}
	seen := make(map[string]bool)
	for _, node := range document.Nodes {
		if node == nil || node.NodeID == "" || seen[node.NodeID] {
			return errors.New("each step needs a unique ID")
		}
		if Kinds[node.Kind] == nil {
			return fmt.Errorf("unknown step kind %q", node.Kind)
		}
		seen[node.NodeID] = true
	}
	for _, edge := range document.Edges {
		if !seen[edge.FromNode] || !seen[edge.ToNode] {
			return errors.New("a connection refers to a missing step")
		}
	}
	return nil
}
