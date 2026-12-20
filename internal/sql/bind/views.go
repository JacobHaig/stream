package bind

import (
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// shared is what the binders of one binding call share: the temporary
// views of the files being bound, and where each window function is
// written.
//
// A temporary view (CREATE TEMPORARY VIEW) is a named query: it is never
// stored, and each table or flow that reads it reads its query in its
// place. A view is bound once, the first time something reads it, so that
// the sources it makes are the same for every reader.
type shared struct {
	cfg   *Config
	views map[string]*tempView
	errs  []error
	// windows maps the position of each row_number() to its file and
	// place, for an error found once the whole query is bound.
	windows map[plan.Pos]windowSite
}

// windowSite is where a window function is written.
type windowSite struct {
	file *ast.File
	pos  ast.Pos
}

func newShared(cfg *Config) *shared {
	return &shared{cfg: cfg, views: map[string]*tempView{}, windows: map[plan.Pos]windowSite{}}
}

type tempView struct {
	file    *ast.File
	create  *ast.CreateView
	node    plan.Node
	binding bool // its query is being bound: a read of it now is a cycle
	bound   bool
}

// add registers a view. It reports whether the name was free.
func (views *shared) add(file *ast.File, create *ast.CreateView) bool {
	name := create.Name.Last()
	if _, taken := views.views[name]; taken {
		return false
	}
	views.views[name] = &tempView{file: file, create: create}
	return true
}

// tempView returns the query of the temporary view of the given name,
// binding it if it is not bound yet. A view that reads itself, directly
// or through other views, is an error at the read that closes the cycle.
func (reader *binder) tempView(pos ast.Pos, name string) (plan.Node, bool) {
	view, found := reader.shared.views[name]
	if !found {
		return nil, false
	}
	if view.binding {
		reader.fail(pos, "temporary view "+name+" reads itself", "a view cannot read itself, directly or through other views")
		return plan.Union{}, true
	}
	if !view.bound {
		reader.shared.bind(view)
	}
	return view.node, true
}

// bind binds the query of a view, with a binder of the view's own file,
// so that errors point into it and its sources are named after it.
func (views *shared) bind(view *tempView) {
	view.binding = true
	viewBinder := newBinder(views.cfg, view.file)
	viewBinder.shared = views
	viewBinder.srcCtx = view.create.Name.Last()
	node := viewBinder.query(view.create.Query, nil)
	if len(view.create.Columns) > 0 {
		node = viewBinder.renameColumns(node, view.create.Name.Pos(), view.create.Columns, "a view")
	}
	view.node, view.binding, view.bound = node, false, true
	if err := viewBinder.err(); err != nil {
		views.errs = append(views.errs, err)
	}
}

// bindRest binds the views nothing has read, so that their errors are
// reported too.
func (views *shared) bindRest() {
	for _, name := range sortedKeys(views.views) {
		if view := views.views[name]; !view.bound {
			views.bind(view)
		}
	}
}
