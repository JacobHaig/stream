package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/observe"
)

// catalogSyncEvery is how often the service writes what it knows about its
// tables into the lake's catalog folder. The write is idempotent and only
// changed files are written, so this is a few reads of small files.
const catalogSyncEvery = 30 * time.Second

// reader returns the catalog reader: the lake's files, the tables of the
// running pipelines, and the server's own size cache.
func (s *Server) catalogReader() *catalog.Reader {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cat == nil {
		s.cat = catalog.NewReader(s.cfg.storage, catalog.Options{
			Live: s.catalogEntries,
			Stats: func(ctx context.Context, location string) (catalog.Stats, bool) {
				st, ok := s.tableStats(ctx, location)
				return catalog.Stats{Rows: st.Rows, Bytes: st.Bytes, Files: st.Files,
					Versions: st.Versions, LastCommit: st.LastCommit}, ok
			},
		})
	}
	return s.cat
}

// catalogName is the name of this server's catalog.
func (s *Server) catalogName() string { return catalog.DefaultCatalog }

// catalogEntries describes every table of the running pipelines in the
// catalog's terms: the schema is the pipeline, and the lineage is the
// pipeline graph, with the tables of other pipelines named in full.
func (s *Server) catalogEntries() []catalog.Entry {
	name := s.catalogName()
	infos := map[string]*observe.PipelineInfo{}
	for _, p := range s.svc.Names() {
		if info, ok := s.svc.Info(p); ok {
			infos[p] = info
		}
	}
	// Every table by its location, so that a source that reads another
	// pipeline's table resolves to that table's name.
	owner := map[string]catalog.Ref{}
	for p, info := range infos {
		for _, t := range info.Tables {
			if t.Location != "" {
				owner[catalog.LocationKey(t.Location)] = catalog.Ref{Catalog: name, Schema: p, Name: t.Name}
			}
		}
	}
	entries := map[catalog.Ref]*catalog.Entry{}
	var order []catalog.Ref
	for p, info := range infos {
		for _, t := range info.Tables {
			ref := catalog.Ref{Catalog: name, Schema: p, Name: t.Name}
			e := &catalog.Entry{Catalog: name, Schema: p, Name: t.Name, Type: tableType(t.Kind),
				Format: catalog.FormatStream, Location: t.Location, Pipeline: p, Properties: t.Properties}
			if t.Schema != nil {
				e.Columns = catalog.Columns(t.Schema)
			}
			entries[ref] = e
			order = append(order, ref)
		}
	}
	// Lineage: each input is a table of this pipeline, a table of another
	// pipeline read through a source, or a plain source.
	for p, info := range infos {
		for _, t := range info.Tables {
			ref := catalog.Ref{Catalog: name, Schema: p, Name: t.Name}
			e := entries[ref]
			for _, in := range t.Inputs {
				up := catalog.SourceRef(strings.TrimPrefix(in, "source:"))
				if src := strings.TrimPrefix(in, "source:"); src != in {
					if si := info.Source(src); si != nil && si.TableLocation != "" {
						if o, ok := owner[catalog.LocationKey(si.TableLocation)]; ok && o != ref {
							up = o.String()
						}
					}
				} else if _, ok := entries[catalog.Ref{Catalog: name, Schema: p, Name: in}]; ok {
					up = catalog.Ref{Catalog: name, Schema: p, Name: in}.String()
				}
				e.Upstream = appendNew(e.Upstream, up)
				if from := refOf(up, name); from != nil {
					if u := entries[*from]; u != nil {
						u.Downstream = appendNew(u.Downstream, ref.String())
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

// refOf parses "catalog.schema.table" back into a reference, or returns
// nil for a source or a name that is not of this catalog.
func refOf(s, catalogName string) *catalog.Ref {
	parts := strings.Split(s, ".")
	if len(parts) != 3 || parts[0] != catalogName {
		return nil
	}
	return &catalog.Ref{Catalog: parts[0], Schema: parts[1], Name: parts[2]}
}

func appendNew(list []string, s string) []string {
	if slices.Contains(list, s) {
		return list
	}
	return append(list, s)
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
func (s *Server) syncCatalog(ctx context.Context) {
	if s.cfg.storage == "" {
		return
	}
	t := time.NewTicker(catalogSyncEvery)
	defer t.Stop()
	for {
		s.syncCatalogOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) syncCatalogOnce(ctx context.Context) {
	entries := s.catalogEntries()
	if len(entries) == 0 {
		return
	}
	snap := catalog.Snapshot{Catalog: s.catalogName(), Tables: entries}
	seen := map[string]bool{}
	for _, e := range entries {
		if e.Schema != "" && !seen[e.Schema] {
			seen[e.Schema] = true
			snap.Schemas = append(snap.Schemas, catalog.SchemaInfo{Name: e.Schema, Pipeline: e.Pipeline})
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	n, err := catalog.Sync(ctx, s.catalogReader().Store(), snap)
	switch {
	case err != nil && ctx.Err() == nil:
		s.cfg.log.Warn("catalog: cannot write the catalog", "lake", s.cfg.storage, "error", err)
	case n > 0:
		s.cfg.log.Info("catalog: registered tables", "files", n, "lake", s.cfg.storage)
	}
}

// ---- handlers ----

// catalogRef returns the three-level name in the request path.
func catalogRef(r *http.Request) catalog.Ref {
	return catalog.Ref{Catalog: r.PathValue("cat"), Schema: r.PathValue("sch"), Name: r.PathValue("tbl")}
}

// writeCatalogError answers 404 for a name the catalog does not hold and
// 500 for a lake that cannot be read.
func writeCatalogError(w http.ResponseWriter, err error) {
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}

func (s *Server) handleCatalogTree(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := background(r)
	defer cancel()
	tree, err := s.catalogReader().Tree(ctx)
	if err != nil && len(tree.Catalogs) == 0 {
		writeCatalogError(w, err)
		return
	}
	if err != nil {
		tree.Error = err.Error()
	}
	writeJSON(w, http.StatusOK, tree)
}

func (s *Server) handleCatalogOne(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := background(r)
	defer cancel()
	c, err := s.catalogReader().Catalog(ctx, r.PathValue("cat"))
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *Server) handleCatalogSchema(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := background(r)
	defer cancel()
	sv, err := s.catalogReader().Schema(ctx, r.PathValue("cat"), r.PathValue("sch"))
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sv)
}

func (s *Server) handleCatalogTable(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := background(r)
	defer cancel()
	d, err := s.catalogReader().Table(ctx, catalogRef(r))
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) handleCatalogPreview(w http.ResponseWriter, r *http.Request) {
	limit, err := intParam(r, "limit", 100, 1000)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := background(r)
	defer cancel()
	p, err := s.catalogReader().Preview(ctx, catalogRef(r), limit)
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
		return
	case err != nil:
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, p)
}
