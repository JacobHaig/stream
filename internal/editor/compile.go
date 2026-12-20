package editor

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Options describe the project in which a draft would run.
type Options struct {
	Root     string // Base folder for relative source paths.
	Storage  string // Table location, part of the table's identity.
	Defaults sqlproject.Defaults
	// Shared are the tables of the project's other pipelines, which this
	// pipeline may read by their names.
	Shared []Shared
	// Bind binds the {{name}} and {{secret:name}} references of a file
	// the draft generates, as the SQL project loader does when it builds
	// the pipeline: the server gives it the pipeline's parameter values
	// and the secrets its identity may read. It returns the text to plan,
	// and whether that text holds a secret's value. The document keeps
	// the references: a secret's value is never in it, nor in what the
	// editor saves. Nil: the text is planned as it is.
	Bind func(file, text string) (bound string, secret bool, err error)
	// Mask puts <secret:name> in place of each secret value in a text,
	// so that a draft that binds a secret has the definitions, and so the
	// change decisions, of the pipeline the loader builds. Nil: no mask.
	Mask func(string) string
}

// Shared is a table another pipeline of the project writes.
type Shared struct {
	Name, Pipeline, Location string
	// AppendOnly is true for a streaming table that only ever adds rows,
	// which a streaming table may then read.
	AppendOnly bool
}

// sharedRows is a table of another pipeline. Until that pipeline writes
// it, it has no columns, as an empty landing folder has none: the steps
// that read it wait rather than fail.
type sharedRows struct{ *table.RowsSource }

func (rows sharedRows) Schema(ctx context.Context) (*row.Schema, error) {
	schema, err := rows.RowsSource.Schema(ctx)
	if err == nil && schema == nil {
		return row.NewSchema()
	}
	return schema, err
}

// appendOnlyRows tells the planner that a shared streaming table only
// adds rows, as the SQL project loader does.
type appendOnlyRows struct{ sharedRows }

func (appendOnlyRows) AppendOnly() bool { return true }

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
	// Offer the other pipelines' tables under the names the SQL project
	// loader gives them, except where this pipeline writes the name.
	defined := map[string]bool{}
	for _, file := range generated.Files {
		masked, _, err := maskReferences(file.Name, file.Text)
		if err != nil {
			continue
		}
		if parsed, err := parser.ParseFile(file.Name, masked); err == nil {
			for _, statement := range parsed.Statements {
				if create, isTable := statement.(*ast.CreateTable); isTable {
					defined[create.Name.Last()] = true
				}
			}
		}
	}
	for _, shared := range options.Shared {
		if defined[shared.Name] {
			continue
		}
		rows := sharedRows{table.Rows(stream.FeedName(shared.Location), shared.Location)}
		var source plan.Source = rows
		if shared.AppendOnly {
			source = appendOnlyRows{rows}
		}
		feed := pipeline.FromSource(source)
		pipeline.View(shared.Name, feed)
		pipeline.View(shared.Pipeline+"."+shared.Name, feed)
		pipeline.View(catalog.DefaultCatalog+"."+shared.Pipeline+"."+shared.Name, feed)
	}
	secret := false
	for _, file := range generated.Files {
		text := file.Text
		if options.Bind != nil {
			bound, holds, err := options.Bind(file.Name, text)
			if err != nil {
				return nil, err
			}
			text, secret = bound, secret || holds
		}
		pipeline.SQLFile(file.Name, text)
	}
	logical, err := (&sqlproject.Pipeline{P: pipeline, Defaults: options.Defaults}).Plan()
	if options.Mask == nil || !secret {
		return logical, err
	}
	if err != nil {
		if masked := options.Mask(err.Error()); masked != err.Error() {
			return nil, errors.New(masked)
		}
		return nil, err
	}
	logical.Mask = options.Mask
	return logical, nil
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
