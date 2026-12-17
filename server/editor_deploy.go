package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/schedule"
)

// The catalog describes the whole workspace. Check the requested pipeline
// again on POST, including changes to the folder since the page opened.
func (srv *Server) canDeploy() bool {
	if !srv.svc.Healthy() {
		return false
	}
	for name := range srv.cfg.deployments {
		if _, _, err := srv.editorProject().Load(name); err == nil {
			return true
		}
	}
	return false
}

func (srv *Server) handleEditorDeploy(writer http.ResponseWriter, request *http.Request) {
	if !srv.editorEnabled() {
		writeError(writer, http.StatusForbidden, "this server has no project folder")
		return
	}
	body, valid := srv.readEditorRequest(writer, request)
	if !valid {
		return
	}
	document := body.Document
	name := document.Pipeline
	if !editor.ValidPipelineName(name) || document.SchemaVersion != editor.DocumentVersion {
		writeError(writer, http.StatusBadRequest, "invalid pipeline name or document version")
		return
	}
	spec, ok := srv.cfg.deployments[name]
	if !ok {
		writeError(writer, http.StatusConflict, "deploy requires a running SQL pipeline with one file named "+name+"/"+name+".sql")
		return
	}
	// Do not queue a second deployment behind the project lock. Even a
	// repeated request for identical SQL would start another update.
	if !srv.editor.deploy.TryLock() {
		writeError(writer, http.StatusConflict, schedule.ErrBusy.Error())
		return
	}
	defer srv.editor.deploy.Unlock()
	if err := srv.editorProject().AttachSource(document); err != nil {
		writeError(writer, http.StatusConflict, err.Error())
		return
	}
	ctx := request.Context()
	var updateID int64
	var sql string
	saved, err := srv.editorProject().Deploy(document, body.BaseRevision, func(persist func() (editor.Saved, error)) error {
		var err error
		updateID, err = srv.svc.Replace(ctx, name, func() (engine.Pipeline, string, error) {
			checked, err := srv.checkDeployment(ctx, document)
			if err != nil {
				return nil, "", err
			}
			sql = checked
			revision, err := persist()
			if err != nil {
				return nil, "", err
			}
			// Use the startup loader so the immutable definition carries the
			// same defaults, budget, lineage and parallelism after a restart.
			loaded, err := sqlproject.Load(sqlproject.Options{Root: srv.cfg.project, Storage: srv.cfg.storage, Opener: srv.cfg.opener}, []sqlproject.Spec{spec})
			if err != nil {
				return nil, "", err
			}
			definition := loaded.Pipelines[0]
			if definition.Src[0] != sql {
				return nil, "", editor.ErrChanged
			}
			return definition, revision.Revision, nil
		})
		return err
	})
	if err != nil {
		status := http.StatusConflict
		switch {
		case errors.Is(err, editor.ErrChanged):
			status = http.StatusPreconditionFailed
		case errors.Is(err, schedule.ErrStopped):
			status = http.StatusServiceUnavailable
		}
		writeError(writer, status, err.Error())
		return
	}
	path := srv.projectRelative(saved.Path)
	srv.editorPublish("saved", map[string]any{"pipeline": name, "path": path, "revision": saved.Revision})
	writeJSON(writer, http.StatusOK, map[string]any{"pipeline": name, "path": path, "revision": saved.Revision, "sql": sql, "update_id": strconv.FormatInt(updateID, 10)})
}

// Recheck under the scheduler reservation. A preview may predate another
// update, and a client can skip the preview entirely.
func (srv *Server) checkDeployment(ctx context.Context, document *editor.Document) (string, error) {
	for _, node := range document.Nodes {
		if node.Kind != "read_files" {
			continue
		}
		folder := node.Field("folder")
		if !filepath.IsAbs(folder) && !strings.Contains(folder, "://") {
			// The SQL loader opens relative paths from the working directory.
			// Drafts open them from the project. Never check a different input.
			working, err := os.Stat(".")
			root, rootErr := os.Stat(srv.cfg.project)
			if err != nil || rootErr != nil || !os.SameFile(working, root) {
				return "", errors.New("use absolute input paths when serving outside the project folder")
			}
		}
	}
	name := document.Pipeline
	options := srv.editorOptions(name)
	result := editor.Validate(ctx, document, options)
	if len(result.Problems) > 0 {
		return "", errors.New(result.Problems[0].Message)
	}
	program, err := editor.CompileDraft(ctx, document, options)
	if err != nil {
		return "", err
	}
	changes, err := engine.PlanChange(ctx, srv.svc.Checkpoints(), name, program)
	if err != nil {
		return "", err
	}
	for _, change := range changes {
		if change.Decision == engine.DecisionBreaking {
			return "", fmt.Errorf("table %s needs a full refresh: %s", change.Table, change.Reason)
		}
	}
	return result.SQL, nil
}
