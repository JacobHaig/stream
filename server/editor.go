package server

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
)

// The editor endpoints serve the workspace editor: the node registry the
// browser builds its forms from, validation against the real planner, a
// preview over a bounded sample, and the SQL round trip.
//
// They are POST plus Server-Sent Events, never a socket: the standard
// library has no WebSocket, and a validation request wants a reply, which
// a POST gives with no correlation ids of our own (§12 of the design).

// editorRoutes adds the editor endpoints to the mux.
func (srv *Server) editorRoutes(api func(string, func(http.ResponseWriter, *http.Request))) {
	api("GET /api/editor/catalog", srv.handleEditorCatalog)
	api("GET /api/editor/sources", srv.handleEditorSources)
	api("GET /api/editor/pipelines", srv.handleEditorPipelines)
	api("GET /api/editor/document/{pipeline}", srv.handleEditorDocument)
	api("GET /api/editor/folders", srv.handleEditorFolders)
	api("POST /api/editor/changes", srv.handleEditorChanges)
	api("POST /api/editor/validate", srv.handleEditorValidate)
	api("POST /api/editor/preview", srv.handleEditorPreview)
	api("GET /api/editor/events", srv.handleEditorEvents)
	// Saving writes a file and deploying replaces a pipeline: they need
	// the editor role, so they are also refused on a read-only server and
	// from another origin (access.go).
	api("POST /api/editor/save", srv.handleEditorSave)
	api("POST /api/editor/deploy", srv.handleEditorDeploy)
}

// editorEnabled reports whether the server has a project folder to edit.
func (srv *Server) editorEnabled() bool { return srv.cfg.project != "" }

// editorProject is the project folder with the pipelines the service runs
// now, so the editor opens and saves each one where it runs from.
func (srv *Server) editorProject() editor.Project {
	running := map[string]editor.Running{}
	for _, name := range srv.svc.Names() {
		current, found := srv.svc.Pipeline(name)
		if !found {
			continue
		}
		var entry editor.Running
		if pipeline, ok := current.(*sqlproject.Pipeline); ok {
			entry.Files = pipeline.Files
			if len(pipeline.Files) == 1 && len(pipeline.Parameters) == 0 && len(pipeline.Secrets) == 0 && len(pipeline.Src) == 1 {
				entry.Text = pipeline.Src[0]
			}
		}
		running[name] = entry
	}
	return editor.Project{Root: srv.cfg.project, Running: running}
}

func (srv *Server) editorOptions(name string) editor.Options {
	options := editor.Options{Storage: srv.cfg.storage, Root: srv.cfg.project}
	if discovery := srv.cfg.discovery; discovery != nil {
		if spec, err := sqlproject.SpecOf(discovery, &config.Pipeline{Settings: discovery.Defaults}); err == nil {
			options.Defaults = spec.Defaults
		}
	}
	for _, spec := range srv.cfg.pipelines {
		if pipeline, ok := spec.p.(*sqlproject.Pipeline); ok && pipeline.Name() == name {
			options.Defaults = pipeline.Defaults
			break
		}
	}
	options.Shared = srv.editorShared(name)
	// The editor shows {{name}} and {{secret:name}} as written; the server
	// binds them here, with the values the pipeline runs with and only
	// the secrets its identity may read. The value of a secret never
	// goes back to the browser (ADR-0039).
	bindings := sqlproject.BindingsOf(srv.editorSpec(name), srv.cfg.secrets)
	options.Bind = func(file, text string) (string, bool, error) {
		expanded, err := sqlproject.Expand(file, text, bindings)
		return expanded.SQL, len(expanded.Secrets) > 0, err
	}
	options.Mask = maskOf(srv.cfg.secrets)
	return options
}

// editorSpec is the spec a pipeline of the editor is built with: the one
// it is deployed with, its entry of stream.yaml with its saved settings,
// or the defaults of folder discovery for a new one. A server without a
// config has none: its pipelines run as the default identity with no
// parameters.
func (srv *Server) editorSpec(name string) sqlproject.Spec {
	srv.editor.mutex.Lock()
	spec, deployed := srv.cfg.deployments[name]
	srv.editor.mutex.Unlock()
	if deployed {
		return spec
	}
	if source, declared := srv.declared(name); declared != nil {
		if spec, err := sqlproject.SpecOf(source, declared, srv.settings.get(name)); err == nil {
			return spec
		}
	}
	if discovery := srv.cfg.discovery; discovery != nil {
		if spec, err := sqlproject.SpecOf(discovery, &config.Pipeline{Name: name, Settings: discovery.Defaults}); err == nil {
			return spec
		}
	}
	return sqlproject.Spec{Name: name}
}

// editorShared lists the tables of the other SQL pipelines the service
// runs. A pipeline reads them by their names, as the SQL project loader
// offers them, so validation and preview must offer them too.
func (srv *Server) editorShared(name string) []editor.Shared {
	var shared []editor.Shared
	for _, other := range srv.svc.Names() {
		current, found := srv.svc.Pipeline(other)
		pipeline, isSQL := current.(*sqlproject.Pipeline)
		if other == name || !found || !isSQL {
			continue
		}
		logical, err := pipeline.Plan()
		if err != nil {
			continue
		}
		for _, table := range logical.Tables {
			location := table.Location
			if location == "" {
				location = plan.TableLocation(srv.cfg.storage, table.Name)
			}
			shared = append(shared, editor.Shared{Name: table.Name, Pipeline: other, Location: location,
				AppendOnly: table.Kind == plan.StreamingTable && table.CDC == nil})
		}
	}
	return shared
}

// handleEditorCatalog serves the node registry and the function list. The
// browser asks for it once and builds every form from it, so adding a
// node kind is a Go change and a reload.
func (srv *Server) handleEditorCatalog(writer http.ResponseWriter, request *http.Request) {
	editable := srv.editorEnabled() && !srv.readOnly(request)
	targets := make(map[string]bool)
	if editable && srv.svc.Healthy() {
		srv.editor.mutex.Lock()
		for name := range srv.cfg.deployments {
			targets[name] = true
		}
		srv.editor.mutex.Unlock()
	}
	writeJSON(writer, http.StatusOK, map[string]any{
		"kinds":          editor.Palette(),
		"functions":      editor.Functions(),
		"editable":       editable,
		"deployable":     srv.canDeploy(targets),
		"deploy_targets": targets,
		"live_pipelines": srv.svc.Names(),
		"discover":       editable && srv.cfg.discovery != nil && srv.svc.Healthy(),
		"configured":     srv.cfg.deployments != nil,
		"project":        srv.cfg.project,
	})
}

// handleEditorPipelines lists the pipelines of the project for the
// editor's index: each one the service runs, wherever its SQL is, and each
// saved one that does not run yet, with whether the editor can open it.
func (srv *Server) handleEditorPipelines(writer http.ResponseWriter, request *http.Request) {
	if !srv.editorEnabled() {
		listed := []editor.Listed{}
		for _, name := range srv.svc.Names() {
			listed = append(listed, editor.Listed{Name: name, Deployed: true,
				Reason: "This server has no project folder. Start stream serve in the project folder to edit pipelines."})
		}
		writeJSON(writer, http.StatusOK, map[string]any{"pipelines": listed})
		return
	}
	listed, err := srv.editorProject().Pipelines()
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, map[string]any{"pipelines": listed})
}

// handleEditorDocument loads a pipeline's SQL into a document. A pipeline
// that is not there yet is an empty canvas, not a 404: starting a new
// pipeline is the first thing a person does. A pipeline that runs but that
// the editor cannot open is a 422 that says why, never an empty canvas:
// a save from that canvas would make a second copy of the pipeline.
func (srv *Server) handleEditorDocument(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("pipeline")
	type loaded struct {
		*editor.Document
		Revision string `json:"revision,omitempty"`
		// Path is the SQL file the editor reads and saves, inside the
		// project and with forward slashes.
		Path string `json:"path,omitempty"`
	}
	empty := &editor.Document{SchemaVersion: editor.DocumentVersion, Pipeline: name,
		Nodes: []*editor.Node{}, Edges: []editor.Edge{}}
	if !srv.editorEnabled() {
		writeJSON(writer, http.StatusOK, loaded{Document: empty})
		return
	}
	project := srv.editorProject()
	path, err := project.File(name)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	document, revision, err := project.Load(name)
	if errors.Is(err, os.ErrNotExist) {
		writeJSON(writer, http.StatusOK, loaded{Document: empty, Path: path})
		return
	}
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, loaded{document, revision, path})
}

// editorRequest is the body of every editor POST: the document, and what
// to do with it.
type editorRequest struct {
	BaseRevision string           `json:"base_revision,omitempty"`
	Document     *editor.Document `json:"document"`
	Node         string           `json:"node,omitempty"`
	Auto         bool             `json:"auto,omitempty"`
	Limit        int              `json:"limit,omitempty"`
	// View picks which part of the preview to answer with: the rows of
	// the step (the default), the comparison with its input, its column
	// profiles, or the whole report.
	View string `json:"view,omitempty"`
	// Side is which rows the view shows: out (the default), in, or the
	// ones the step dropped.
	Side string `json:"side,omitempty"`
}

func (srv *Server) readEditorRequest(writer http.ResponseWriter, request *http.Request) (*editorRequest, bool) {
	var body editorRequest
	if err := jsonv2.UnmarshalRead(http.MaxBytesReader(writer, request.Body, 4<<20), &body, jsonv2.RejectUnknownMembers(true)); err != nil {
		writeError(writer, http.StatusBadRequest, "the request body is not a document: "+err.Error())
		return nil, false
	}
	if body.Document == nil {
		writeError(writer, http.StatusBadRequest, "the request has no document")
		return nil, false
	}
	if body.Document.SchemaVersion != editor.DocumentVersion {
		writeError(writer, http.StatusBadRequest, "unsupported editor document version")
		return nil, false
	}
	for _, node := range body.Document.Nodes {
		if node == nil {
			writeError(writer, http.StatusBadRequest, "the document contains a missing step")
			return nil, false
		}
	}
	if err := srv.checkEditorSources(request.Context(), body.Document); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return nil, false
	}
	return &body, true
}

func (srv *Server) handleEditorChanges(writer http.ResponseWriter, request *http.Request) {
	body, valid := srv.readEditorRequest(writer, request)
	if !valid {
		return
	}
	name := body.Document.Pipeline
	if !editor.ValidPipelineName(name) {
		writeError(writer, http.StatusBadRequest, "choose a pipeline name before checking changes")
		return
	}
	if srv.editorEnabled() && editor.ValidPipelineName(body.Document.Pipeline) {
		if err := srv.editorProject().AttachSource(body.Document); err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
	}
	ctx := request.Context()
	program, err := editor.CompileDraft(ctx, body.Document, srv.editorOptions(name))
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	changes, err := engine.PlanChange(ctx, srv.cfg.checkpoints, name, program)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "could not compare with the last checkpoint: "+err.Error())
		return
	}
	type change struct {
		Table    string          `json:"table"`
		Decision engine.Decision `json:"decision"`
		Reason   string          `json:"reason"`
	}
	report := make([]change, len(changes))
	for index, item := range changes {
		report[index] = change{item.Table, item.Decision, item.Reason}
	}
	writeJSON(writer, http.StatusOK, map[string]any{"changes": report})
}

func (srv *Server) handleEditorValidate(writer http.ResponseWriter, request *http.Request) {
	body, valid := srv.readEditorRequest(writer, request)
	if !valid {
		return
	}
	if srv.editorEnabled() && editor.ValidPipelineName(body.Document.Pipeline) {
		if err := srv.editorProject().AttachSource(body.Document); err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
	}
	result := editor.Validate(request.Context(), body.Document, srv.editorOptions(body.Document.Pipeline))
	result.Generation = srv.editorNextGeneration()
	srv.editorPublish("validated", map[string]any{
		"pipeline": body.Document.Pipeline, "generation": result.Generation,
		"problems": len(result.Problems), "took_ms": result.TookMs})
	writeJSON(writer, http.StatusOK, result)
}

// handleEditorPreview runs a draft over a bounded sample and answers in the
// inspector's shape, so the rows of a step on the canvas and the rows of a
// running pipeline are drawn by the same panel. Nothing is written.
func (srv *Server) handleEditorPreview(writer http.ResponseWriter, request *http.Request) {
	body, valid := srv.readEditorRequest(writer, request)
	if !valid {
		return
	}
	budget := editor.DefaultPreviewBudget
	if body.Limit > 0 && body.Limit <= maxInspectRows {
		budget.Show = body.Limit
	}
	ctx := request.Context()
	if body.Auto {
		budget.Rows = min(budget.Rows, 100)
		budget.Show = min(budget.Show, 100)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	report, err := editor.PreviewNode(ctx, body.Document, body.Node, srv.editorOptions(body.Document.Pipeline), budget)
	if body.Auto && ctx.Err() == context.DeadlineExceeded {
		writeError(writer, http.StatusRequestTimeout, "Preview took longer than 10 seconds. Check the source connection or request rows manually.")
		return
	}
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	step := report.Step(report.Focus)
	if step == nil {
		writeError(writer, http.StatusNotFound, "no step "+strconv.Quote(body.Node)+" in this document")
		return
	}
	ask := rowsAsk{pipeline: body.Document.Pipeline, asked: body.Node, node: report.Focus,
		side: inspect.Side(body.Side), source: inspect.FromPreview, limit: budget.Show}
	if ask.side == "" {
		ask.side = inspect.SideOut
	}
	switch body.View {
	case "compare":
		writeJSON(writer, http.StatusOK, previewComparison(report, step, ask))
	case "profile":
		writeJSON(writer, http.StatusOK, previewProfileSet(report, step, ask))
	case "report":
		query, queryErr := body.Document.StepSQL(body.Node)
		if queryErr != nil {
			query = "-- " + queryErr.Error()
		}
		writeJSON(writer, http.StatusOK, struct {
			*inspect.Report
			StepSQL string `json:"step_sql"`
		}{report, query})
	default:
		writeJSON(writer, http.StatusOK, previewRows(report, step, ask))
	}
}

// handleEditorSave writes the pipeline as SQL. It refuses to write a
// document that does not compile, because a file that cannot be loaded is
// worse than no file.
func (srv *Server) handleEditorSave(writer http.ResponseWriter, request *http.Request) {
	if !srv.editorEnabled() {
		writeError(writer, http.StatusForbidden, "this server has no project folder to save into")
		return
	}
	if srv.readOnly(request) {
		writeError(writer, http.StatusForbidden, "this server is read-only")
		return
	}
	body, valid := srv.readEditorRequest(writer, request)
	if !valid || !srv.permit(writer, request, config.RoleEditor, body.Document.Pipeline, "saving a pipeline") {
		return
	}
	// A name the editor cannot open must not become a second copy of a
	// running pipeline in a new folder.
	if _, err := srv.editorProject().File(body.Document.Pipeline); err != nil {
		if _, refused := errors.AsType[*editor.NotEditableError](err); refused {
			writeError(writer, http.StatusConflict, "Could not save. "+err.Error())
			return
		}
	}
	options := srv.editorOptions(body.Document.Pipeline)
	result := editor.Validate(request.Context(), body.Document, options)
	if failures := result.Errors(); len(failures) > 0 {
		writeJSON(writer, http.StatusConflict, map[string]any{
			"error": "Could not save. " + failures[0].Message, "problems": result.Problems})
		return
	}
	if srv.editorEnabled() && editor.ValidPipelineName(body.Document.Pipeline) {
		if err := srv.editorProject().AttachSource(body.Document); err != nil {
			writeError(writer, http.StatusPreconditionFailed, err.Error())
			return
		}
	}
	// Per-step validation also accepts unfinished graphs. Check the exact
	// output SQL before replacing a working pipeline.
	program, err := editor.CompileDraft(request.Context(), body.Document, options)
	if err != nil {
		writeError(writer, http.StatusConflict, err.Error())
		return
	}
	// A duplicate output would make the next service startup fail even if
	// the user never presses Deploy. Catch known owners before writing SQL.
	for _, name := range srv.svc.Names() {
		current, _ := srv.svc.Pipeline(name)
		owner, ok := current.(*sqlproject.Pipeline)
		if !ok || name == body.Document.Pipeline {
			continue
		}
		for _, output := range program.Tables() {
			if slices.Contains(owner.Tables, output.Name) {
				writeError(writer, http.StatusConflict, fmt.Sprintf("Pipeline %q already writes %q. Choose a different output table name before saving.", name, output.Name))
				return
			}
		}
	}
	saved, err := srv.editorProject().Save(body.Document, body.BaseRevision)
	if errors.Is(err, editor.ErrChanged) {
		writeError(writer, http.StatusPreconditionFailed, err.Error())
		return
	}
	if _, refused := errors.AsType[*editor.NotEditableError](err); refused {
		writeError(writer, http.StatusConflict, "Could not save. "+err.Error())
		return
	}
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	path := srv.projectRelative(saved.Path)
	srv.editorPublish("saved", map[string]any{"pipeline": body.Document.Pipeline, "path": path, "revision": saved.Revision})
	writeJSON(writer, http.StatusOK, map[string]any{"path": path, "sql": saved.SQL, "revision": saved.Revision})
}

// projectRelative writes a path inside the project as the person sees it
// from the project folder, with forward slashes: "shop/shop.sql", not the
// whole path down from the drive. A path outside the project is left
// whole, because shortening it would hide where it is.
func (srv *Server) projectRelative(path string) string {
	relative, err := filepath.Rel(srv.cfg.project, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return filepath.ToSlash(path)
	}
	return filepath.ToSlash(relative)
}

// ---- the editor's event stream ----

// editorHub broadcasts what one editor did to every other editor. It is
// the same transport the dashboard already uses: Server-Sent Events with
// a retry and a keepalive, and nothing of our own on the wire.
type editorHub struct {
	deploy      sync.Mutex
	mutex       sync.Mutex
	generation  int
	subscribers map[chan editorMessage]struct{}
}

type editorMessage struct {
	kind string
	data []byte
}

func (hub *editorHub) subscribe() chan editorMessage {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	if hub.subscribers == nil {
		hub.subscribers = map[chan editorMessage]struct{}{}
	}
	channel := make(chan editorMessage, 32)
	hub.subscribers[channel] = struct{}{}
	return channel
}

func (hub *editorHub) unsubscribe(channel chan editorMessage) {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	delete(hub.subscribers, channel)
	close(channel)
}

func (hub *editorHub) publish(kind string, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	for channel := range hub.subscribers {
		select {
		case channel <- editorMessage{kind: kind, data: data}:
		default: // a subscriber too slow to keep up reconnects and asks again
		}
	}
}

func (hub *editorHub) nextGeneration() int {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	hub.generation++
	return hub.generation
}

func (srv *Server) editorPublish(kind string, payload any) { srv.editor.publish(kind, payload) }
func (srv *Server) editorNextGeneration() int              { return srv.editor.nextGeneration() }

func (srv *Server) handleEditorEvents(writer http.ResponseWriter, request *http.Request) {
	controller := http.NewResponseController(writer)
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("X-Accel-Buffering", "no")
	_ = controller.SetWriteDeadline(time.Time{})
	writer.WriteHeader(http.StatusOK)
	if _, err := fmt.Fprint(writer, "retry: 3000\n\n"); err != nil {
		return
	}
	if controller.Flush() != nil {
		return
	}
	messages := srv.editor.subscribe()
	defer srv.editor.unsubscribe(messages)
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-request.Context().Done():
			return
		case <-keepalive.C:
			if _, err := fmt.Fprint(writer, ": keepalive\n\n"); err != nil {
				return
			}
		case message, open := <-messages:
			if !open {
				return
			}
			if _, err := fmt.Fprintf(writer, "event: %s\ndata: %s\n\n", message.kind, message.data); err != nil {
				return
			}
		}
		if controller.Flush() != nil {
			return
		}
	}
}

// ---- the folder browser ----

// editorFolder is one folder the folder browser shows.
type editorFolder struct {
	Name string `json:"name"`
	// Path is the folder inside the project, with forward slashes: what
	// the browser asks for to open it.
	Path string `json:"path"`
	// Full is the whole path, which is what a source's folder field
	// holds: a relative one would be read from wherever the server was
	// started.
	Full string `json:"full"`
	// DataFiles counts the files a source can read directly inside, so a
	// person can see which folder is the one the files land in.
	DataFiles int `json:"data_files"`
}

// editorFolders is one folder of the project, opened.
type editorFolders struct {
	Path      string         `json:"path"`
	Full      string         `json:"full"`
	Parent    string         `json:"parent"`
	Top       bool           `json:"top"`
	DataFiles int            `json:"data_files"`
	Folders   []editorFolder `json:"folders"`
}

// handleEditorFolders lists the folders inside one folder of the project,
// for a source's folder browser. It opens nothing outside the project:
// the folder is opened through os.Root, so neither ".." nor a link can
// lead it out, and the dashboard may be reached by other people.
func (srv *Server) handleEditorFolders(writer http.ResponseWriter, request *http.Request) {
	if !srv.editorEnabled() {
		writeError(writer, http.StatusNotFound, "this server has no project folder to browse")
		return
	}
	asked := strings.Trim(filepath.ToSlash(request.URL.Query().Get("path")), "/")
	if asked == "." {
		asked = ""
	}
	root, err := os.OpenRoot(srv.cfg.project)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	defer root.Close()
	entries, err := readRootDir(root, asked)
	if err != nil {
		writeError(writer, http.StatusNotFound, "no folder "+strconv.Quote(asked)+" inside the project")
		return
	}
	opened := editorFolders{Path: asked, Full: filepath.ToSlash(filepath.Join(srv.cfg.project, filepath.FromSlash(asked))),
		Top: asked == "", Folders: []editorFolder{}}
	if asked != "" {
		opened.Parent = strings.TrimPrefix(path.Dir(asked), ".")
	}
	for _, entry := range entries {
		name := entry.Name()
		if dataFile(entry) {
			opened.DataFiles++
		}
		// Hidden folders and the engine's own (_lake, _editor,
		// _checkpoints) are not where files land.
		if !entry.IsDir() || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			continue
		}
		inside := path.Join(asked, name)
		folder := editorFolder{Name: name, Path: inside,
			Full: filepath.ToSlash(filepath.Join(srv.cfg.project, filepath.FromSlash(inside)))}
		if children, err := readRootDir(root, inside); err == nil {
			for _, child := range children {
				if dataFile(child) {
					folder.DataFiles++
				}
			}
		}
		opened.Folders = append(opened.Folders, folder)
	}
	writeJSON(writer, http.StatusOK, opened)
}

// readRootDir lists a folder under root, sorted by name.
func readRootDir(root *os.Root, inside string) ([]fs.DirEntry, error) {
	if inside == "" {
		inside = "."
	}
	folder, err := root.Open(filepath.FromSlash(inside))
	if err != nil {
		return nil, err
	}
	defer folder.Close()
	entries, err := folder.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(left, right int) bool { return entries[left].Name() < entries[right].Name() })
	return entries, nil
}

// dataFile reports whether an entry is a file a source can read.
func dataFile(entry fs.DirEntry) bool {
	if entry.IsDir() {
		return false
	}
	switch strings.ToLower(filepath.Ext(entry.Name())) {
	case ".json", ".jsonl", ".ndjson", ".csv":
		return true
	}
	return false
}
