package server

import (
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// The lineage routes answer what `stream lineage` does, from the running
// service: the same graph, the same walks and the same JSON types. They
// only read.

// LineageGraph is the answer of GET /api/lineage.
type LineageGraph struct {
	lineage.Graph
	// Incomplete names the tables with no lineage yet, as "pipeline.table":
	// their pipeline has not compiled, because an input it reads is not
	// there. Every walk of the graph misses what they read.
	Incomplete []string `json:"incomplete,omitempty"`
}

// LineageTrace is the answer of GET /api/lineage/{p}/{t}/trace: the columns
// that one column comes from, through every table on the way.
type LineageTrace struct {
	lineage.ColumnRef
	Steps      []lineage.Step `json:"steps"`
	Incomplete []string       `json:"incomplete,omitempty"`
}

// LineageImpact is the answer of GET /api/lineage/{p}/{t}/impact: every
// column that depends on one column, across pipelines.
type LineageImpact struct {
	lineage.ColumnRef
	Columns    []lineage.ColumnRef `json:"columns"`
	Incomplete []string            `json:"incomplete,omitempty"`
}

// lineageGraph builds the graph of every table of the service, with each
// source that reads another pipeline's table linked to that table.
func (server *Server) lineageGraph() LineageGraph {
	graph := LineageGraph{Graph: lineage.Graph{Tables: []lineage.Table{}}}
	owners := server.owners()
	for _, pipeline := range server.svc.Names() {
		info, found := server.svc.Info(pipeline)
		if !found {
			continue
		}
		for _, described := range info.Tables {
			if described.Lineage == nil {
				graph.Incomplete = append(graph.Incomplete, pipeline+"."+described.Name)
				continue
			}
			graph.Add(*described.Lineage)
		}
		for _, source := range info.Sources {
			if source.TableLocation == "" {
				continue
			}
			if owner, owned := owners[table.NormalizeLocation(source.TableLocation)]; owned {
				graph.Link(source.Name, lineage.TableRef(owner.Pipeline, owner.Table))
			}
		}
	}
	slices.Sort(graph.Incomplete)
	return graph
}

func (server *Server) handleLineage(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, server.lineageGraph())
}

// handleLineageTable answers one table's column lineage, one hop deep.
func (server *Server) handleLineageTable(writer http.ResponseWriter, request *http.Request) {
	info, pipeline, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	if info.Lineage == nil {
		noLineage(writer, pipeline, info.Name)
		return
	}
	writeJSON(writer, http.StatusOK, info.Lineage)
}

// noLineage answers for a table whose pipeline has not compiled. That is a
// state of the service and not a wrong name, so it is not a 404.
func noLineage(writer http.ResponseWriter, pipeline, table string) {
	writeError(writer, http.StatusConflict, fmt.Sprintf(
		"table %s.%s has no lineage yet: its pipeline has not compiled, because an input it reads is not there", pipeline, table))
}

// tracedColumn reads the column query parameter and checks that the table
// has it.
func tracedColumn(writer http.ResponseWriter, request *http.Request, pipeline string, info *observe.TableInfo) (string, bool) {
	column := request.URL.Query().Get("column")
	switch {
	case column == "":
		writeError(writer, http.StatusBadRequest, "column is required")
	case info.Lineage == nil:
		noLineage(writer, pipeline, info.Name)
	case info.Lineage.Column(column) == nil:
		writeError(writer, http.StatusNotFound, fmt.Sprintf("the definition of %s.%s has no column %s",
			pipeline, info.Name, strconv.Quote(column)))
	default:
		return column, true
	}
	return "", false
}

func (server *Server) handleLineageTrace(writer http.ResponseWriter, request *http.Request) {
	info, pipeline, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	column, found := tracedColumn(writer, request, pipeline, info)
	if !found {
		return
	}
	graph, ref := server.lineageGraph(), lineage.TableRef(pipeline, info.Name)
	out := LineageTrace{ColumnRef: lineage.ColumnRef{Ref: ref, Column: column}, Steps: graph.Trace(ref, column),
		Incomplete: graph.Incomplete}
	if out.Steps == nil {
		out.Steps = []lineage.Step{}
	}
	writeJSON(writer, http.StatusOK, out)
}

// handleLineageImpact takes a table or, as the name of something a pipeline
// reads, a source: what depends on a column of the raw files is the same
// question.
func (server *Server) handleLineageImpact(writer http.ResponseWriter, request *http.Request) {
	var asked lineage.ColumnRef
	if info, known := server.svc.Info(request.PathValue("p")); known && info.Table(request.PathValue("t")) == nil &&
		info.Source(request.PathValue("t")) != nil {
		// A source's columns are not all in the plan, so a name nothing
		// reads is an empty answer and not an error.
		asked = lineage.ColumnRef{Ref: lineage.SourceRef(request.PathValue("t")), Column: request.URL.Query().Get("column")}
		if asked.Column == "" {
			writeError(writer, http.StatusBadRequest, "column is required")
			return
		}
	} else {
		table, pipeline, found := server.tableOr404(writer, request)
		if !found {
			return
		}
		column, found := tracedColumn(writer, request, pipeline, table)
		if !found {
			return
		}
		asked = lineage.ColumnRef{Ref: lineage.TableRef(pipeline, table.Name), Column: column}
	}
	graph := server.lineageGraph()
	out := LineageImpact{ColumnRef: asked, Columns: graph.Impact(asked.Ref, asked.Column), Incomplete: graph.Incomplete}
	if out.Columns == nil {
		out.Columns = []lineage.ColumnRef{}
	}
	writeJSON(writer, http.StatusOK, out)
}

// handleLineageVersion answers what one committed version was made from:
// its epochs and their files, and the contract it was written under.
func (server *Server) handleLineageVersion(writer http.ResponseWriter, request *http.Request) {
	info, pipeline, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	number, err := strconv.ParseInt(request.PathValue("version"), 10, 64)
	if err != nil || number < 1 {
		writeError(writer, http.StatusBadRequest, "version must be a positive integer")
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	versions, err := lineage.Versions(ctx, info.Location, lineage.VersionOptions{Version: number})
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	if len(versions) == 0 {
		writeError(writer, http.StatusNotFound, fmt.Sprintf("table %s.%s has no version %d in its log", pipeline, info.Name, number))
		return
	}
	// Contracts are recorded in the pipeline's own lake, which a Go
	// pipeline may set apart from the server's.
	lake := server.cfg.storage
	if planned, err := server.planOf(pipeline); err == nil {
		lake = cmp.Or(planned.Storage, lake)
	}
	if lake != "" {
		if err := catalog.Open(lake).JoinContracts(ctx, lineage.TableRef(pipeline, info.Name), versions); err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
	}
	writeJSON(writer, http.StatusOK, versions[0])
}
