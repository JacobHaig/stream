package bind

import (
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// At is the version a time-travel read names: FROM t AT (VERSION => 2),
// AT (TIMESTAMP => '...') or AT (TAG => 'name'). Exactly one field is set.
type At struct {
	Version   int64
	Timestamp time.Time
	Tag       string
}

// tableLocationer is implemented by the change feed of a stored table, as
// a SQL project offers the tables of its other pipelines.
type tableLocationer interface{ TableLocation() string }

// timeTravel binds t AT (...): the rows of a stored table at one version.
func (queryBinder *binder) timeTravel(ref *ast.TableName, name string, scope *scope) plan.Node {
	travel := ref.Travel
	if ref.Stream {
		queryBinder.fail(travel.AtPos, "STREAM("+name+") cannot have AT (...): an older version of a table is one fixed set of rows, not a stream",
			"read it without STREAM, in a materialized view")
		return plan.Union{}
	}
	if queryBinder.streaming != "" {
		queryBinder.fail(travel.AtPos, "streaming table "+queryBinder.streaming+" cannot read "+name+" AT (...): an older version of a table is one fixed set of rows, not a stream of new ones",
			"read it in a materialized view")
		return plan.Union{}
	}
	travelAt, valid := queryBinder.travelValue(travel)
	if !valid {
		return plan.Union{}
	}
	location, found := queryBinder.storedTable(ref.Name.Pos(), name, scope, "AT (...)")
	if !found {
		return plan.Union{}
	}
	if queryBinder.cfg.Sources == nil {
		queryBinder.fail(travel.AtPos, "cannot read "+name+" AT (...): no source factory is configured", "")
		return plan.Union{}
	}
	source, err := queryBinder.cfg.Sources.ReadTableAt(location, travelAt)
	if err != nil {
		queryBinder.fail(travel.AtPos, err.Error(), "")
		return plan.Union{}
	}
	return Alias(plan.Scan{Source: source}, name)
}

// travelValue reads the value of an AT clause.
func (queryBinder *binder) travelValue(travel *ast.TimeTravel) (At, bool) {
	literal, _ := travel.Value.(*ast.Literal)
	switch travel.Kind {
	case "VERSION":
		if literal != nil && literal.Kind == ast.LitInt {
			if version, err := strconv.ParseInt(strings.TrimRight(literal.Value, "LSY"), 10, 64); err == nil && version >= 1 {
				return At{Version: version}, true
			}
		}
		queryBinder.fail(travel.Value.Pos(), "VERSION => takes a version number, from 1", "AT (VERSION => 2)")
	case "TIMESTAMP":
		if literal != nil && (literal.Kind == ast.LitString || literal.Kind == ast.LitTimestamp || literal.Kind == ast.LitDate) {
			if value, err := row.ParseTimestamp(literal.Value); err == nil {
				return At{Timestamp: value.Time()}, true
			}
		}
		queryBinder.fail(travel.Value.Pos(), "TIMESTAMP => takes a time as text, such as '2026-12-01 10:00:00' (UTC unless it names a zone)", "AT (TIMESTAMP => '2026-12-01T10:00:00Z')")
	case "TAG":
		if literal != nil && literal.Kind == ast.LitString && literal.Value != "" {
			return At{Tag: literal.Value}, true
		}
		queryBinder.fail(travel.Value.Pos(), "TAG => takes the name of a tag as text", "AT (TAG => 'before_migration'); list tags with stream tag list")
	}
	return At{}, false
}

// storedTable returns the location of a stored table that a time-travel
// read names: a table of another pipeline (offered as a view over its
// change feed) or a table location. what names the construct, for errors.
func (queryBinder *binder) storedTable(pos ast.Pos, name string, scope *scope, what string) (string, bool) {
	if _, isCTE := scope.lookup(name); isCTE {
		queryBinder.fail(pos, what+" reads a stored table, and "+name+" is a common table expression", "")
		return "", false
	}
	if _, isTemporary := queryBinder.shared.views[name]; isTemporary {
		queryBinder.fail(pos, what+" reads a stored table, and "+name+" is a temporary view, which is not stored", "")
		return "", false
	}
	if view, isView := queryBinder.cfg.Views[name]; isView {
		if scan, isScan := view.(plan.Scan); isScan {
			if stored, isStored := scan.Source.(tableLocationer); isStored && stored.TableLocation() != "" {
				return stored.TableLocation(), true
			}
		}
		queryBinder.fail(pos, what+" reads a stored table, and "+name+" is a view", "")
		return "", false
	}
	if isLocation(name) {
		return name, true
	}
	if queryBinder.tables[name] {
		queryBinder.fail(pos, what+" reads a table of another pipeline or a table location, and "+name+" is a table of this pipeline",
			"move the query to a pipeline that reads "+name)
		return "", false
	}
	candidates := append(sortedKeys(queryBinder.cfg.Views), scope.names()...)
	queryBinder.fail(pos, "unknown table "+name, DidYouMean(name, candidates))
	return "", false
}

// tableChanges binds table_changes('table', first, last): the changes that
// versions first to last made to a stored table.
func (queryBinder *binder) tableChanges(call *ast.TableFunc) plan.Node {
	const usage = "table_changes('orders', 2, 5): the table, then the first and the last version"
	if call.Stream {
		queryBinder.fail(call.Pos(), "STREAM table_changes(...) is not supported: table_changes reads a fixed range of versions once", "read it without STREAM, in a materialized view")
		return plan.Union{}
	}
	if queryBinder.streaming != "" {
		queryBinder.fail(call.Pos(), "streaming table "+queryBinder.streaming+" cannot read table_changes(...): it reads a fixed range of versions once, not a stream",
			"read it in a materialized view, or read the change feed with STREAM(table)")
		return plan.Union{}
	}
	if len(call.Args) != 3 {
		queryBinder.fail(call.Pos(), "table_changes takes three arguments", usage)
		return plan.Union{}
	}
	text, _ := call.Args[0].(*ast.Literal)
	if text == nil || text.Kind != ast.LitString || text.Value == "" {
		queryBinder.fail(call.Args[0].Pos(), "the first argument of table_changes is the table's name as text", usage)
		return plan.Union{}
	}
	var versions [2]int64
	for index, arg := range call.Args[1:] {
		literal, _ := arg.(*ast.Literal)
		var err error
		if literal != nil && literal.Kind == ast.LitInt {
			versions[index], err = strconv.ParseInt(strings.TrimRight(literal.Value, "LSY"), 10, 64)
		}
		if literal == nil || literal.Kind != ast.LitInt || err != nil || versions[index] < 1 {
			queryBinder.fail(arg.Pos(), "a version of table_changes is a number, from 1", usage)
			return plan.Union{}
		}
	}
	if versions[1] < versions[0] {
		queryBinder.fail(call.Args[2].Pos(), "the last version of table_changes is before the first", usage)
		return plan.Union{}
	}
	name := text.Value
	if !isLocation(name) {
		var parts ast.ObjectName
		for _, part := range strings.Split(name, ".") {
			parts = append(parts, &ast.Ident{NamePos: text.ValuePos, Name: part})
		}
		resolved, known := queryBinder.resolve(parts)
		if !known {
			return plan.Union{}
		}
		name = resolved
	}
	location, found := queryBinder.storedTable(text.ValuePos, name, nil, "table_changes")
	if !found {
		return plan.Union{}
	}
	if queryBinder.cfg.Sources == nil {
		queryBinder.fail(call.Pos(), "cannot read table_changes: no source factory is configured", "")
		return plan.Union{}
	}
	source, err := queryBinder.cfg.Sources.TableChanges(location, versions[0], versions[1])
	if err != nil {
		queryBinder.fail(call.Pos(), err.Error(), "")
		return plan.Union{}
	}
	var node plan.Node = plan.Scan{Source: source}
	if call.Alias != nil {
		node = queryBinder.alias(node, call.Alias)
	}
	return node
}
