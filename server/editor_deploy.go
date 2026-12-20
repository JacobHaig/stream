package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/contracts"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/schedule"
)

// The catalog describes the whole workspace. Check the requested pipeline
// again on POST, including changes to the folder since the page opened.
func (srv *Server) canDeploy(targets map[string]bool) bool {
	for name := range targets {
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
	if !srv.permit(writer, request, config.RoleEditor, name, "deploying a pipeline") {
		return
	}
	if !editor.ValidPipelineName(name) || document.SchemaVersion != editor.DocumentVersion {
		writeError(writer, http.StatusBadRequest, "invalid pipeline name or document version")
		return
	}
	// Do not queue a second deployment behind the project lock. Even a
	// repeated request for identical SQL would start another update.
	if !srv.editor.deploy.TryLock() {
		writeError(writer, http.StatusConflict, schedule.ErrBusy.Error())
		return
	}
	defer srv.editor.deploy.Unlock()
	srv.editor.mutex.Lock()
	spec, known := srv.cfg.deployments[name]
	srv.editor.mutex.Unlock()
	var fresh *config.Pipeline
	var trigger schedule.Trigger
	if !known {
		if _, exists := srv.svc.Pipeline(name); exists || srv.cfg.discovery == nil {
			writeError(writer, http.StatusConflict, "Live deployment requires a repeatable SQL pipeline with one file named "+name+".sql. If your project lists pipelines explicitly, add it to the configuration and restart stream serve.")
			return
		}
		if body.BaseRevision == "" {
			writeError(writer, http.StatusConflict, "Save the new pipeline as SQL before deploying.")
			return
		}
		var err error
		fresh, err = srv.cfg.discovery.DiscoverPipeline(name)
		if err == nil {
			trigger, err = Trigger(fresh.Trigger)
		}
		if err == nil {
			spec, err = sqlproject.SpecOf(srv.cfg.discovery, fresh, srv.settings.get(fresh.Name))
		}
		if err != nil {
			writeError(writer, http.StatusConflict, err.Error())
			return
		}
	}
	ctx := request.Context()
	var updateID int64
	var sql string
	saved, err := srv.editorProject().Deploy(document, body.BaseRevision, func(draft *editor.Document, persist func() (editor.Saved, error)) error {
		var err error
		prepare := func() (engine.Pipeline, string, error) {
			checked, err := srv.checkDeployment(ctx, draft)
			if err != nil {
				return nil, "", err
			}
			sql = checked
			revision, err := persist()
			if err != nil {
				return nil, "", err
			}
			if known {
				// Read the spec under the reservation: a settings change
				// updates it under the same reservation, so a deploy
				// never reinstalls settings from before a save.
				srv.editor.mutex.Lock()
				spec = srv.cfg.deployments[name]
				srv.editor.mutex.Unlock()
			}
			// Use the startup loader so the immutable definition carries the
			// same defaults, budget, lineage and parallelism after a restart.
			// A pipeline of the configured project is loaded with the others,
			// so that it reads their tables by name as it did at start.
			var definition *sqlproject.Pipeline
			if known && srv.cfg.source != nil && slices.ContainsFunc(srv.cfg.source.Pipelines, func(declared *config.Pipeline) bool {
				return declared.Name == name
			}) {
				definition, err = srv.buildPipeline(name, spec)
			} else {
				var loaded *sqlproject.Project
				loaded, err = sqlproject.Load(sqlproject.Options{Root: srv.cfg.project, Storage: srv.cfg.storage, Opener: srv.cfg.opener, Secrets: srv.cfg.secrets}, []sqlproject.Spec{spec})
				if err == nil {
					definition = loaded.Pipelines[0]
				}
			}
			if err != nil {
				return nil, "", err
			}
			// The definition holds the SQL with its references bound;
			// the draft holds them as written.
			bound, err := sqlproject.Expand(name+".sql", sql, sqlproject.BindingsOf(spec, srv.cfg.secrets))
			if err != nil {
				return nil, "", err
			}
			if definition.Src[0] != bound.SQL {
				return nil, "", editor.ErrChanged
			}
			return definition, revision.Revision, nil
		}
		if fresh != nil {
			updateID, err = srv.svc.Create(ctx, name, trigger, prepare, schedule.Origin("sql", originPath(srv.cfg.project, fresh)), schedule.Freshness(fresh.Freshness))
			if err == nil {
				srv.editor.mutex.Lock()
				srv.cfg.deployments[name] = spec
				srv.editor.mutex.Unlock()
			}
		} else {
			updateID, err = srv.svc.Replace(ctx, name, prepare, schedule.ReplacedBy(actorOf(request)))
		}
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
	srv.rec.ActionEvent(name, actorOf(request), "deployed", "info",
		fmt.Sprintf("revision %s of %s deployed; update %d applies it", saved.Revision, path, updateID))
	srv.editorPublish("saved", map[string]any{"pipeline": name, "path": path, "revision": saved.Revision})
	writeJSON(writer, http.StatusOK, map[string]any{"pipeline": name, "path": path, "revision": saved.Revision, "sql": sql, "update_id": strconv.FormatInt(updateID, 10)})
}

// Recheck under the scheduler reservation. A preview may predate another
// update, and a client can skip the preview entirely.
func (srv *Server) checkDeployment(ctx context.Context, document *editor.Document) (string, error) {
	for _, node := range document.Nodes {
		folder := node.Field("folder")
		if node.Kind == "read_delta" {
			folder = node.Field("location")
		} else if node.Kind != "read_files" {
			continue
		}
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
	if failures := result.Errors(); len(failures) > 0 {
		return "", errors.New(failures[0].Message)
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
	if err := srv.checkReaders(ctx, name, program); err != nil {
		return "", err
	}
	return result.SQL, nil
}

// checkReaders refuses a contract change that breaks a table's readers and
// that no new major version announces, as stream validate does (ADR-0038).
// The contracts in force are the ones the catalog recorded last.
func (srv *Server) checkReaders(ctx context.Context, pipeline string, program *plan.Program) error {
	lake := cmp.Or(program.Storage(), srv.cfg.storage)
	if lake == "" {
		return nil
	}
	store := catalog.Open(lake)
	for _, table := range program.Tables() {
		diff, found, err := contracts.AgainstRecord(ctx, store, pipeline, table.Name, table.Contract)
		if err != nil {
			return err
		}
		if refusal := diff.Refusal(); found && refusal != "" {
			return errors.New(refusal)
		}
	}
	return nil
}
