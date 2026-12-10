package typed

import (
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
)

// Pipeline is the definition of a set of tables and the streams between
// them. Define it with the Read and table methods and the Stream operators,
// then call Build. A Pipeline is not safe for concurrent definition.
type Pipeline struct {
	name        string
	storage     string
	parallelism int
	defs        []nodeDef
	sources     map[string]bool
	tables      map[string]bool
	errs        []error
}

// nodeDef records how to build one node of the graph.
type nodeDef struct {
	// build returns a new node. Build calls it once per graph, so every
	// graph gets fresh operator state.
	build func() dataflow.Node
	// retracts says why the node's output can contain negative weights; ""
	// means the output is append-only.
	retracts string
}

// PipelineOption configures a Pipeline.
type PipelineOption func(*Pipeline)

// Storage sets the default location of the pipeline's tables. A table is
// stored at the URL joined with its name: Storage("s3://lake/sales") stores
// table "orders" at "s3://lake/sales/orders". Query parameters stay at the
// end ("s3://b/p?region=x" gives "s3://b/p/orders?region=x").
func Storage(url string) PipelineOption {
	return func(p *Pipeline) { p.storage = url }
}

// Parallelism sets how many nodes of the pipeline run at the same time. The
// default is runtime.GOMAXPROCS(0).
func Parallelism(n int) PipelineOption {
	return func(p *Pipeline) {
		if n < 1 {
			p.errorf("Parallelism(%d): must be at least 1", n)
		}
		p.parallelism = n
	}
}

// NewPipeline returns an empty pipeline. The name is stable across runs: it
// keys the pipeline's checkpoints.
func NewPipeline(name string, opts ...PipelineOption) *Pipeline {
	p := &Pipeline{
		name:        name,
		parallelism: runtime.GOMAXPROCS(0),
		sources:     map[string]bool{},
		tables:      map[string]bool{},
	}
	if err := checkName(name); err != nil {
		p.errorf("pipeline name: %v", err)
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Name returns the pipeline name.
func (p *Pipeline) Name() string { return p.name }

// Build validates the definition and returns a new runnable graph with fresh
// operator state. It checks that:
//
//   - the pipeline has at least one table, and table names are unique;
//   - source names are unique;
//   - every option has the right row type and is allowed for its table kind;
//   - AUTO CDC tables have Key and SequenceBy;
//   - streaming tables and AUTO CDC tables read append-only streams;
//   - no function argument is nil and no stream comes from another pipeline.
//
// All problems are reported together.
func (p *Pipeline) Build() (*dataflow.Graph, error) {
	errs := p.errs
	if len(p.tables) == 0 {
		errs = append(errs, errors.New("the pipeline has no tables"))
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("stream: pipeline %q: %w", p.name, errors.Join(errs...))
	}
	g := dataflow.NewGraph(p.name, p.parallelism)
	for i, d := range p.defs {
		if id := g.Add(d.build()); int(id) != i {
			panic("stream: node IDs out of order")
		}
	}
	return g, nil
}

// errorf records a definition error; Build reports it.
func (p *Pipeline) errorf(format string, args ...any) {
	p.errs = append(p.errs, fmt.Errorf(format, args...))
}

// add appends a node definition and returns its ID.
func (p *Pipeline) add(d nodeDef) dataflow.NodeID {
	p.defs = append(p.defs, d)
	return dataflow.NodeID(len(p.defs) - 1)
}

// retracts returns why stream id can contain negative weights, or "".
func (p *Pipeline) retracts(id dataflow.NodeID) string {
	if int(id) < 0 || int(id) >= len(p.defs) {
		return ""
	}
	return p.defs[id].retracts
}

// owns checks that s belongs to p and records an error if it does not.
func owns[T comparable](p *Pipeline, op string, s Stream[T]) {
	switch {
	case s.p == nil:
		p.errorf("%s: the zero Stream is not a stream; streams come from Pipeline methods", op)
	case s.p != p:
		p.errorf("%s: the stream belongs to pipeline %q, not %q", op, s.p.name, p.name)
	}
}

// need records an error when a function argument is nil.
func need(p *Pipeline, ok bool, op, what string) {
	if !ok {
		p.errorf("%s: %s is nil", op, what)
	}
}

// checkName validates a pipeline, table or source name. Table names become
// part of a storage path, so they cannot contain separators.
func checkName(name string) error {
	switch {
	case name == "":
		return errors.New("empty name")
	case name == "." || name == "..":
		return fmt.Errorf("invalid name %q", name)
	case strings.ContainsAny(name, "/\\?#%*:\"<>| \t\r\n"):
		return fmt.Errorf("invalid name %q: use letters, digits, '-', '_' and '.'", name)
	}
	return nil
}

// TableLocation returns where a pipeline with Storage(storageURL) stores the
// table name: the URL path joined with the name, with any query parameters
// kept at the end. TableLocation("s3://b/lake?region=x", "orders") is
// "s3://b/lake/orders?region=x". It returns "" when storageURL is "". Use it
// to find another pipeline's table without that Pipeline value.
//
// A storage URL without a scheme is a local path (storage.OpenDefault reads
// it that way). Its separators become '/', so that the result never mixes
// the two forms on Windows: TableLocation(`C:\lake`, "orders") is
// "C:/lake/orders", not `C:\lake/orders`.
//
// It returns the same location as stream.TableLocation and
// plan.TableLocation for every input; TestTableLocation in api_test.go
// pins that.
func TableLocation(storageURL, name string) string {
	if storageURL == "" {
		return ""
	}
	path, query, hasQuery := strings.Cut(storageURL, "?")
	if !strings.Contains(path, "://") {
		path = filepath.ToSlash(path)
	}
	path = strings.TrimRight(path, "/") + "/" + name
	if hasQuery {
		path += "?" + query
	}
	return path
}
