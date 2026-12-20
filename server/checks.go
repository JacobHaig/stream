package server

import (
	"errors"
	"net/http"
	"strings"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// handleChecks answers GET /api/pipelines/{p}/checks: the check runs of
// a pipeline, newest first, those of its updates and its checks-only runs.
func (s *Server) handleChecks(w http.ResponseWriter, r *http.Request) {
	p, ok := s.pipelineOr404(w, r.PathValue("p"))
	if !ok {
		return
	}
	limit, err := intParam(r, "limit", 20, 200)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, observe.Checks{Pipeline: p.Name, Runs: s.rec.Checks(p.Name, limit)})
}

// handleChecksRun answers POST /api/pipelines/{p}/checks/run: it measures
// every gate of the pipeline again over its stored tables, with nothing
// recomputed, and answers what it measured. The query parameter table
// (repeated, or comma-separated) limits it to some tables.
func (s *Server) handleChecksRun(w http.ResponseWriter, r *http.Request) {
	p, ok := s.pipelineOr404(w, r.PathValue("p"))
	if !ok {
		return
	}
	var tables []string
	for _, value := range r.URL.Query()["table"] {
		for name := range strings.SplitSeq(value, ",") {
			if name = strings.TrimSpace(name); name != "" {
				tables = append(tables, name)
			}
		}
	}
	actor := actorOf(r)
	checks, err := s.svc.RunChecks(r.Context(), p.Name, schedule.By(actor), schedule.Tables(tables...))
	switch {
	case errors.Is(err, engine.ErrUnknownTable):
		writeError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, engine.ErrTypedChecks):
		writeError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, schedule.ErrStopped):
		writeError(w, http.StatusServiceUnavailable, "the service is not running")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, observe.CheckRunOf(checks, actor))
}
