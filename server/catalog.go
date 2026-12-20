package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/masking"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/observe"
)

// catalogSyncEvery is how often the service writes what it knows about its
// tables into the lake's catalog folder. The write is idempotent and only
// changed files are written, so this is a few reads of small files.
const catalogSyncEvery = 30 * time.Second

// catalogRetryEvery is how soon the catalog is written again while a
// pipeline still has no lineage, which is the normal state of a pipeline
// that reads a table another pipeline has not written yet. It compiles as
// soon as the input exists, and the catalog should not lag a whole tick
// behind it.
const catalogRetryEvery = 2 * time.Second

// reader returns the catalog reader: the lake's files, the tables of the
// running pipelines, and the server's own size cache.
func (server *Server) catalogReader() *catalog.Reader {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.cat == nil {
		server.cat = catalog.NewReader(server.cfg.storage, catalog.Options{
			Live: server.catalogEntries,
			Stats: func(ctx context.Context, location string) (catalog.Stats, bool) {
				stats, found := server.tableStats(ctx, location)
				return catalog.Stats{Rows: stats.Rows, Bytes: stats.Bytes, Files: stats.Files,
					Versions: stats.Versions, LastCommit: stats.LastCommit}, found
			},
		})
	}
	return server.cat
}

// catalogName is the name of this server's catalog.
func (server *Server) catalogName() string { return catalog.DefaultCatalog }

// catalogEntries describes every table of the running pipelines in the
// catalog's terms: the schema is the pipeline, and the lineage is the
// pipeline graph, with the tables of other pipelines named in full.
func (server *Server) catalogEntries() []catalog.Entry {
	name := server.catalogName()
	infos := map[string]*observe.PipelineInfo{}
	for _, pipeline := range server.svc.Names() {
		if info, found := server.svc.Info(pipeline); found {
			infos[pipeline] = info
		}
	}
	// Every table by its location, so that a source that reads another
	// pipeline's table resolves to that table's name.
	owner := map[string]catalog.Ref{}
	for pipeline, info := range infos {
		for _, table := range info.Tables {
			if table.Location != "" {
				owner[catalog.LocationKey(table.Location)] = catalog.Ref{Catalog: name, Schema: pipeline, Name: table.Name}
			}
		}
	}
	entries := map[catalog.Ref]*catalog.Entry{}
	var order []catalog.Ref
	for pipeline, info := range infos {
		for _, table := range info.Tables {
			ref := catalog.Ref{Catalog: name, Schema: pipeline, Name: table.Name}
			entry := &catalog.Entry{Catalog: name, Schema: pipeline, Name: table.Name, Type: tableType(table.Kind),
				Format: catalog.FormatStream, Location: table.Location, Pipeline: pipeline, Properties: table.Properties}
			if table.Schema != nil {
				entry.Columns = catalog.Columns(table.Schema)
			}
			entries[ref] = entry
			order = append(order, ref)
		}
	}
	// Lineage: each input is a table of this pipeline, a table of another
	// pipeline read through a source, or a plain source.
	for pipeline, info := range infos {
		for _, table := range info.Tables {
			ref := catalog.Ref{Catalog: name, Schema: pipeline, Name: table.Name}
			entry := entries[ref]
			for _, input := range upstreamNames(table) {
				upstream := catalog.SourceRef(strings.TrimPrefix(input, "source:"))
				if src := strings.TrimPrefix(input, "source:"); src != input {
					if sourceInfo := info.Source(src); sourceInfo != nil && sourceInfo.TableLocation != "" {
						if ownerRef, ok := owner[catalog.LocationKey(sourceInfo.TableLocation)]; ok && ownerRef != ref {
							upstream = ownerRef.String()
						}
					}
				} else if _, ok := entries[catalog.Ref{Catalog: name, Schema: pipeline, Name: input}]; ok {
					upstream = catalog.Ref{Catalog: name, Schema: pipeline, Name: input}.String()
				}
				entry.Upstream = appendNew(entry.Upstream, upstream)
				if from := refOf(upstream, name); from != nil {
					if upstreamEntry := entries[*from]; upstreamEntry != nil {
						upstreamEntry.Downstream = appendNew(upstreamEntry.Downstream, ref.String())
					}
				}
			}
		}
	}
	out := make([]catalog.Entry, 0, len(order))
	for _, ref := range order {
		out = append(out, *entries[ref])
	}
	return out
}

// upstreamNames returns what a table reads, in the form the catalog's
// lineage uses: a table of the same pipeline by name, a source as
// "source:<name>".
//
// It is the projection of the table's column lineage onto tables, so the
// catalog and `stream lineage` always agree: one graph, two views of it. A
// table whose pipeline did not compile has no lineage, and then the plan's
// own input list is all there is.
func upstreamNames(table *observe.TableInfo) []string {
	if table.Lineage == nil {
		return table.Inputs
	}
	var out []string
	for _, ref := range table.Lineage.TableEdges() {
		name := ref.Name
		if ref.Kind == lineage.KindSource {
			name = "source:" + ref.Name
		}
		out = appendNew(out, name)
	}
	return out
}

// refOf parses "catalog.schema.table" back into a reference, or returns
// nil for a source or a name that is not of this catalog.
func refOf(fullName, catalogName string) *catalog.Ref {
	parts := strings.Split(fullName, ".")
	if len(parts) != 3 || parts[0] != catalogName {
		return nil
	}
	return &catalog.Ref{Catalog: parts[0], Schema: parts[1], Name: parts[2]}
}

func appendNew(list []string, value string) []string {
	if slices.Contains(list, value) {
		return list
	}
	return append(list, value)
}

// tableType maps a pipeline's table kind to a catalog table type.
func tableType(kind string) string {
	switch kind {
	case observe.KindMaterializedView:
		return catalog.TypeMaterializedView
	case observe.KindAutoCDC:
		return catalog.TypeAutoCDC
	case observe.KindAutoCDCHistory:
		return catalog.TypeAutoCDCHistory
	case observe.KindStreamingTable:
		return catalog.TypeStreamingTable
	case "":
		return catalog.TypeTable
	}
	return kind
}

// syncCatalog writes what the service knows about its tables into the
// lake, at start and every catalogSyncEvery. Nothing in an update waits
// for it, and a failure is logged and retried at the next tick.
func (server *Server) syncCatalog(ctx context.Context) {
	if server.cfg.storage == "" {
		return
	}
	for {
		wait := catalogSyncEvery
		if !server.syncCatalogOnce(ctx) {
			wait = catalogRetryEvery
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// syncCatalogOnce writes the catalog and the lineage snapshots once. It
// reports whether every table it knows has lineage; when one does not, the
// caller comes back sooner. Only syncCatalog calls it, so its record of
// what it has written needs no lock.
func (server *Server) syncCatalogOnce(ctx context.Context) bool {
	entries := server.catalogEntries()
	if len(entries) == 0 {
		return false
	}
	snap := catalog.Snapshot{Catalog: server.catalogName(), Tables: entries}
	seen := map[string]bool{}
	for _, entry := range entries {
		if entry.Schema != "" && !seen[entry.Schema] {
			seen[entry.Schema] = true
			snap.Schemas = append(snap.Schemas, catalog.SchemaInfo{Name: entry.Schema, Pipeline: entry.Pipeline})
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	complete := server.syncLineage(ctx)
	written, err := catalog.Sync(ctx, server.catalogReader().Store(), snap)
	switch {
	case err != nil && ctx.Err() == nil:
		server.cfg.log.Warn("catalog: cannot write the catalog", "lake", server.cfg.storage, "error", err)
	case written > 0:
		server.cfg.log.Info("catalog: registered tables", "files", written, "lake", server.cfg.storage)
	}
	return complete
}

// syncLineage writes one lineage snapshot per table into the lake, keyed
// by the table's definition fingerprint. A definition change writes a new
// snapshot and leaves the old one readable, so the lineage of a version
// written under the old definition is still there.
//
// Writing the same plan again costs one read per table: a snapshot whose
// bytes are already right is not written. Nothing in an update waits for
// this, and a failure is logged and retried at the next tick.
func (server *Server) syncLineage(ctx context.Context) bool {
	store := lineage.Open(server.cfg.storage)
	written, complete := 0, true
	for _, pipeline := range server.svc.Names() {
		info, found := server.svc.Info(pipeline)
		if !found {
			continue
		}
		for _, table := range info.Tables {
			if table.Lineage == nil {
				// The pipeline has not compiled: its inputs are not
				// all there yet. Come back for it.
				complete = false
				continue
			}
			key := pipeline + "/" + table.Name + "/" + table.Lineage.DefinitionFingerprint
			if server.lineageWritten[key] {
				continue
			}
			// A column's expression may hold a secret's literal.
			wrote, err := store.Write(ctx, masking.Strings(*table.Lineage, maskOf(server.cfg.secrets)))
			if err != nil {
				complete = false
				server.cfg.log.Warn("catalog: cannot write lineage", "table", table.Name, "error", err)
				continue
			}
			if server.lineageWritten == nil {
				server.lineageWritten = map[string]bool{}
			}
			server.lineageWritten[key] = true
			if wrote {
				written++
			}
		}
	}
	if written > 0 {
		server.cfg.log.Info("catalog: registered lineage", "files", written, "lake", server.cfg.storage)
	}
	return complete
}

// ---- handlers ----

// catalogRef returns the three-level name in the request path.
func catalogRef(request *http.Request) catalog.Ref {
	return catalog.Ref{Catalog: request.PathValue("cat"), Schema: request.PathValue("sch"), Name: request.PathValue("tbl")}
}

// writeCatalogError answers 404 for a name the catalog does not hold and
// 500 for a lake that cannot be read.
func writeCatalogError(writer http.ResponseWriter, err error) {
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(writer, http.StatusNotFound, err.Error())
		return
	}
	writeError(writer, http.StatusInternalServerError, err.Error())
}

func (server *Server) handleCatalogTree(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := background(request)
	defer cancel()
	tree, err := server.catalogReader().Tree(ctx)
	if err != nil && len(tree.Catalogs) == 0 {
		writeCatalogError(writer, err)
		return
	}
	if err != nil {
		tree.Error = err.Error()
	}
	writeJSON(writer, http.StatusOK, tree)
}

func (server *Server) handleCatalogOne(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := background(request)
	defer cancel()
	catalogView, err := server.catalogReader().Catalog(ctx, request.PathValue("cat"))
	if err != nil {
		writeCatalogError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, catalogView)
}

func (server *Server) handleCatalogSchema(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := background(request)
	defer cancel()
	schemaView, err := server.catalogReader().Schema(ctx, request.PathValue("cat"), request.PathValue("sch"))
	if err != nil {
		writeCatalogError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, schemaView)
}

func (server *Server) handleCatalogTable(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := background(request)
	defer cancel()
	tableView, err := server.catalogReader().Table(ctx, catalogRef(request))
	if err != nil {
		writeCatalogError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, tableView)
}

func (server *Server) handleCatalogPreview(writer http.ResponseWriter, request *http.Request) {
	limit, err := intParam(request, "limit", 100, 1000)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	preview, err := server.catalogReader().Preview(ctx, catalogRef(request), limit)
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(writer, http.StatusNotFound, err.Error())
		return
	case err != nil:
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, preview)
}
