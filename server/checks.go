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
func (srv *Server) handleChecks(writer http.ResponseWriter, request *http.Request) {
	pipeline, found := srv.pipelineOr404(writer, request.PathValue("p"))
	if !found {
		return
	}
	limit, err := intParam(request, "limit", 20, 200)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, observe.Checks{Pipeline: pipeline.Name, Runs: srv.rec.Checks(pipeline.Name, limit)})
}

// handleChecksRun answers POST /api/pipelines/{p}/checks/run: it measures
// every gate of the pipeline again over its stored tables, with nothing
// recomputed, and answers what it measured. The query parameter table
// (repeated, or comma-separated) limits it to some tables.
func (srv *Server) handleChecksRun(writer http.ResponseWriter, request *http.Request) {
	pipeline, found := srv.pipelineOr404(writer, request.PathValue("p"))
	if !found {
		return
	}
	var tables []string
	for _, value := range request.URL.Query()["table"] {
		for name := range strings.SplitSeq(value, ",") {
			if name = strings.TrimSpace(name); name != "" {
				tables = append(tables, name)
			}
		}
	}
	actor := actorOf(request)
	checks, err := srv.svc.RunChecks(request.Context(), pipeline.Name, schedule.By(actor), schedule.Tables(tables...))
	switch {
	case errors.Is(err, engine.ErrUnknownTable):
		writeError(writer, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, engine.ErrTypedChecks):
		writeError(writer, http.StatusConflict, err.Error())
		return
	case errors.Is(err, schedule.ErrStopped):
		writeError(writer, http.StatusServiceUnavailable, "the service is not running")
		return
	case err != nil:
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, observe.CheckRunOf(checks, actor))
}
