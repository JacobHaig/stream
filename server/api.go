package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/metrics"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server/internal/ui"
	"github.com/uhstray-io/stream/table"
)

// routes builds the handler. Every route goes through route, which gives
// it the role routeAccess names (access.go).
func (s *Server) routes() *http.ServeMux {
	mux := http.NewServeMux()
	api := func(pattern string, h func(w http.ResponseWriter, r *http.Request)) {
		s.route(mux, pattern, http.HandlerFunc(h))
	}
	api("GET /api/info", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, http.StatusOK, s.info(r)) })
	api("GET /api/compute", s.handleCompute)
	api("GET /api/pipelines", s.handlePipelines)
	api("GET /api/pipelines/{p}", s.handlePipeline)
	api("GET /api/pipelines/{p}/updates", s.handleUpdates)
	api("GET /api/pipelines/{p}/quality", s.handleQuality)
	api("GET /api/pipelines/{p}/settings", s.handleSettingsGet)
	api("GET /api/pipelines/{p}/settings/records/{hash}", s.handleSettingsRecord)
	api("GET /api/pipelines/{p}/settings/history", s.handleSettingsHistory)
	api("GET /api/pipelines/{p}/settings/history/{version}", s.handleSettingsVersion)
	api("GET /api/pipelines/{p}/settings/diff", s.handleSettingsDiff)
	api("GET /api/pipelines/{p}/settings/patch", s.handleSettingsPatch)
	api("GET /api/settings/drift", s.handleDrift)
	api("POST /api/pipelines/{p}/settings/rollback", s.handleSettingsRollback)
	api("PUT /api/pipelines/{p}/settings", s.handleSettingsPut)
	api("PUT /api/pipelines/{p}/run-as", s.handleRunAsPut)
	api("GET /api/identities", s.handleIdentities)
	api("DELETE /api/pipelines/{p}/settings", s.handleSettingsDelete)
	api("GET /api/pipelines/{p}/updates/{id}", s.handleUpdate)
	api("GET /api/pipelines/{p}/checks", s.handleChecks)
	api("POST /api/pipelines/{p}/checks/run", s.handleChecksRun)
	api("GET /api/tables/{p}/{t}", s.handleTable)
	api("GET /api/tables/{p}/{t}/preview", s.handlePreview)
	api("GET /api/catalog", s.handleCatalogTree)
	api("GET /api/catalog/{cat}", s.handleCatalogOne)
	api("GET /api/catalog/{cat}/{sch}", s.handleCatalogSchema)
	api("GET /api/catalog/{cat}/{sch}/{tbl}", s.handleCatalogTable)
	api("GET /api/catalog/{cat}/{sch}/{tbl}/preview", s.handleCatalogPreview)
	api("GET /api/lineage", s.handleLineage)
	api("GET /api/lineage/{p}/{t}", s.handleLineageTable)
	api("GET /api/lineage/{p}/{t}/trace", s.handleLineageTrace)
	api("GET /api/lineage/{p}/{t}/impact", s.handleLineageImpact)
	api("GET /api/lineage/{p}/{t}/versions/{version}", s.handleLineageVersion)
	api("GET /api/workloads", s.handleWorkloads)
	api("GET /api/metrics", s.handleMetrics)
	api("GET /api/log", s.handleLog)
	api("GET /api/events", s.handleEvents)
	api("GET /api/schema/stream.yaml", schemaHandler(config.StreamSchema))
	api("GET /api/schema/settings", schemaHandler(config.SettingsSchema))
	s.inspectRoutes(api)
	s.versionRoutes(api)
	s.editorRoutes(api)
	s.backfillRoutes(api)
	// Each control action is its own route, so the access table gives
	// each its role. Any other action is a 404.
	for _, action := range controlActions {
		api("POST /api/pipelines/{p}/"+action, s.handleControl(action))
	}
	api("POST /api/pipelines/{p}/{action}", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "unknown action "+strconv.Quote(r.PathValue("action"))+": want "+strings.Join(controlActions[:len(controlActions)-1], ", ")+" or "+controlActions[len(controlActions)-1])
	})
	api("/api/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "no such endpoint: "+r.Method+" "+r.URL.Path)
	})
	if s.cfg.metrics {
		api("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", metrics.ContentType)
			_ = s.met.Registry.WriteText(w)
		})
	}
	// The probes need no token and say only a status word: the reason a
	// server is not ready (paths, SQL) is in GET /api/info, behind the token.
	api("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !s.svc.Healthy() {
			http.Error(w, "not running", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("ok\n"))
	})
	api("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ok, _ := s.svc.Ready()
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if !ok {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("not ready\n"))
			return
		}
		w.Write([]byte("ready\n"))
	})
	if s.cfg.dashboard {
		// The dashboard's own files hold no data, so a browser loads them
		// without the token; the UI then asks for the token and sends it
		// to /api. The Host check still applies.
		s.route(mux, "/", s.hostGuard(s.dashboardHandler()))
	}
	return mux
}

// controlActions are the control actions of a pipeline, each a POST to
// /api/pipelines/{p}/<action>.
var controlActions = []string{"run", "full-refresh", "pause", "resume", "cancel"}

// guard applies the Host check, the token, and the role the route needs.
// A route that changes something (it needs more than the viewer role)
// also gets the read-only and same-origin rules. pipelineRoute says the
// pattern has {p}: the role is checked on that pipeline.
func (s *Server) guard(h http.Handler, needed config.Role, pipelineRoute bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// API answers are live data: never cache them.
		w.Header().Set("Cache-Control", "no-store")
		if !s.hostOK(w, r) {
			return
		}
		who := s.anonymous(r)
		if s.authEnabled() {
			named, authenticated := s.authenticate(r)
			if !authenticated {
				w.Header().Set("WWW-Authenticate", `Bearer realm="stream"`)
				writeError(w, http.StatusUnauthorized, "a bearer token is required")
				return
			}
			who = named
		}
		r = withCaller(r, who)
		if needed != config.RoleViewer {
			if s.readOnly(r) {
				writeError(w, http.StatusForbidden, "control actions are disabled: the server listens on a non-loopback address without a token")
				return
			}
			if o := r.Header.Get("Origin"); o != "" {
				u, err := url.Parse(o)
				if err != nil || u.Host != r.Host {
					writeError(w, http.StatusForbidden, "control actions from another origin are refused")
					return
				}
			}
		}
		pipeline := ""
		if pipelineRoute {
			pipeline = r.PathValue("p")
		}
		if !s.permit(w, r, needed, pipeline, r.Method+" "+r.URL.Path) {
			return
		}
		h.ServeHTTP(w, r)
	})
}

// hostGuard applies only the Host check: for the dashboard's static files.
func (s *Server) hostGuard(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.hostOK(w, r) {
			h.ServeHTTP(w, r)
		}
	})
}

// hostOK sets the nosniff header and, when the server listens only on
// loopback, refuses other Host names (against DNS rebinding). It writes the
// error and returns false when it refuses.
func (s *Server) hostOK(w http.ResponseWriter, r *http.Request) bool {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if s.loopback() && !loopbackHost(r.Host) {
		writeError(w, http.StatusForbidden, "this server answers only loopback host names")
		return false
	}
	return true
}

// uiETags returns a strong ETag for each file of fsys, from a hash of its
// content. http.FileServer then answers If-None-Match with 304.
func uiETags(fsys fs.FS) map[string]string {
	tags := map[string]string{}
	_ = fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		tags[name] = `"` + hex.EncodeToString(sum[:12]) + `"`
		return nil
	})
	return tags
}

// eventStream reports whether a path is read with EventSource, which
// cannot set an Authorization header and so sends the token in the query.
func eventStream(path string) bool {
	return path == "/api/events" || strings.HasPrefix(path, "/api/inspect/") && strings.HasSuffix(path, "/tap")
}

// dashboardHandler serves the embedded UI, with index.html for client
// routes. Each file has an ETag from its content and Cache-Control:
// no-cache, so the browser asks again on each load and gets a short 304
// when the file is the same, but never keeps an old file after the binary
// changes.
func (s *Server) dashboardHandler() http.Handler {
	files := http.FileServerFS(ui.FS())
	etags := uiETags(ui.FS())
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		w.Header().Set("Content-Security-Policy",
			"default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		name := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if name == "" {
			name = "index.html"
		}
		w.Header().Set("Cache-Control", "no-cache")
		if _, err := fs.Stat(ui.FS(), name); err != nil {
			w.Header().Set("ETag", etags["index.html"])
			r2 := r.Clone(r.Context())
			r2.URL.Path = "/"
			files.ServeHTTP(w, r2)
			return
		}
		if tag, ok := etags[name]; ok {
			w.Header().Set("ETag", tag)
		}
		files.ServeHTTP(w, r)
	})
}

// ---- helpers ----

// schemaHandler serves a JSON Schema.
func schemaHandler(schema []byte) func(http.ResponseWriter, *http.Request) {
	return func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/schema+json")
		writer.Write(schema)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// intParam reads an integer query parameter with a default: an integer
// from 1 to maxV. A larger value is an error too, so a client learns the
// limit instead of getting fewer rows than it asked for without a reason.
func intParam(r *http.Request, name string, def, maxV int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > maxV {
		return 0, fmt.Errorf("%s must be an integer from 1 to %d", name, maxV)
	}
	return n, nil
}

func (s *Server) pipelineOr404(w http.ResponseWriter, name string) (observe.Pipeline, bool) {
	p, ok := s.svc.Snapshot(name)
	if !ok {
		writeError(w, http.StatusNotFound, "no pipeline "+strconv.Quote(name))
	}
	return p, ok
}

// ---- handlers ----

func (s *Server) handlePipelines(w http.ResponseWriter, r *http.Request) {
	ps := s.svc.Pipelines()
	writeJSON(w, http.StatusOK, observe.PipelineList{Now: time.Now().UTC(), Pipelines: ps, Links: s.links()})
}

func (s *Server) handlePipeline(w http.ResponseWriter, r *http.Request) {
	p, ok := s.pipelineOr404(w, r.PathValue("p"))
	if !ok {
		return
	}
	info, _ := s.svc.Info(p.Name)
	tr, _ := s.svc.Trigger(p.Name)
	d := observe.PipelineDetail{Pipeline: p, Now: time.Now().UTC(), Sources: s.svc.Sources(p.Name),
		Graph: s.graph(r.Context(), p.Name, info),
		Config: map[string]any{"name": p.Name, "trigger": tr.API(), "origin": p.Origin,
			"checkpoints": strings.TrimRight(s.cfg.checkpoints, "/") + "/" + p.Name}}
	if p.Path != "" {
		d.Config["sql"] = p.Path
	}
	if info != nil && info.CompileError != "" {
		d.Config["compile_error"] = info.CompileError
	}
	if info != nil {
		if locs := tableLocations(info); len(locs) > 0 {
			d.Config["storage"] = commonDir(locs)
		}
	}
	writeJSON(w, http.StatusOK, d)
}

func tableLocations(info *observe.PipelineInfo) []string {
	var out []string
	for _, t := range info.Tables {
		if t.Location != "" {
			out = append(out, t.Location)
		}
	}
	return out
}

// commonDir returns the folder that holds every location (the pipeline's
// storage, usually).
func commonDir(locs []string) string {
	dir := path.Dir(strings.TrimRight(locs[0], "/"))
	for _, l := range locs[1:] {
		for dir != "." && dir != "/" && !strings.HasPrefix(l, dir+"/") {
			dir = path.Dir(dir)
		}
	}
	return dir
}

func (s *Server) handleUpdates(w http.ResponseWriter, r *http.Request) {
	p, ok := s.pipelineOr404(w, r.PathValue("p"))
	if !ok {
		return
	}
	limit, err := intParam(r, "limit", 50, 500)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var before int64
	if v := r.URL.Query().Get("before"); v != "" {
		if before, err = strconv.ParseInt(v, 10, 64); err != nil || before < 1 {
			writeError(w, http.StatusBadRequest, "before must be an update id")
			return
		}
	}
	list := s.rec.Updates(p.Name, before, limit+1)
	out := observe.UpdateList{Updates: list}
	if len(list) > limit {
		out.Updates = list[:limit]
		out.Before = strconv.FormatInt(list[limit-1].ID, 10)
	}
	if out.Updates == nil {
		out.Updates = []observe.Update{}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleUpdate(w http.ResponseWriter, r *http.Request) {
	p, ok := s.pipelineOr404(w, r.PathValue("p"))
	if !ok {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "the update id must be a number")
		return
	}
	u, ok := s.rec.Update(p.Name, id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Sprintf("pipeline %s has no update %d in its history", p.Name, id))
		return
	}
	writeJSON(w, http.StatusOK, u)
}

// handleWorkloads answers what runs now, what comes next and the finished
// updates of a window: since and before bound when they ended, and limit
// caps how many come back (20 by default).
func (s *Server) handleWorkloads(w http.ResponseWriter, r *http.Request) {
	window := observe.FinishedWindow{}
	var err error
	if window.Since, err = timeParam(r, "since"); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if window.Before, err = timeParam(r, "before"); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if window.Limit, err = intParam(r, "limit", 20, maxFinished); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	out := observe.Workloads{Now: time.Now().UTC(), Running: []observe.Workload{}, Queued: []observe.QueuedPipeline{},
		Waiting: []observe.WaitingPipeline{}, Scheduled: []observe.ScheduledCheck{}}
	out.Recent, out.RecentMore = s.rec.Finished(window)
	for _, p := range s.svc.Pipelines() {
		if u, ok := s.rec.Current(p.Name); ok && u.State == observe.UpdateRunning {
			flows := u.Flows
			for i := range flows {
				flows[i].Operators, flows[i].Plan, flows[i].SQL = nil, "", ""
			}
			out.Running = append(out.Running, observe.Workload{Pipeline: p.Name, Update: u.Summary(), Flows: flows})
		}
		if p.Queued != nil {
			out.Queued = append(out.Queued, observe.QueuedPipeline{Pipeline: p.Name, Reason: p.Queued.Reason, Since: p.Queued.Since,
				Pool: p.Queued.Pool, Priority: p.Priority})
		}
		if p.Waiting != nil {
			out.Waiting = append(out.Waiting, observe.WaitingPipeline{Pipeline: p.Name, Reason: *p.Waiting})
		}
		if p.NextCheck != nil {
			out.Scheduled = append(out.Scheduled, observe.ScheduledCheck{Pipeline: p.Name, Trigger: p.Trigger, NextCheck: *p.NextCheck})
		}
	}
	slices.SortFunc(out.Scheduled, func(a, b observe.ScheduledCheck) int { return a.NextCheck.Compare(b.NextCheck) })
	writeJSON(w, http.StatusOK, out)
}

// maxFinished is the most finished updates one workloads answer holds.
const maxFinished = 1000

// timeParam reads a time query parameter, written in RFC 3339 or in unix
// milliseconds. A missing one is the zero time.
func timeParam(request *http.Request, name string) (time.Time, error) {
	text := request.URL.Query().Get(name)
	if text == "" {
		return time.Time{}, nil
	}
	if millis, err := strconv.ParseInt(text, 10, 64); err == nil {
		return time.UnixMilli(millis), nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, text); err == nil {
		return parsed, nil
	}
	return time.Time{}, fmt.Errorf("%s must be RFC 3339 or unix milliseconds", name)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	since, err := timeParam(r, "since")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.sampler.Snapshot(time.Now(), since))
}

func (s *Server) handleLog(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := intParam(r, "limit", 200, 2000)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	f := observe.EventFilter{Pipeline: q.Get("pipeline"), Type: q.Get("type"), Level: q.Get("level"), Limit: limit}
	if v := q.Get("update"); v != "" {
		if f.UpdateID, err = strconv.ParseInt(v, 10, 64); err != nil {
			writeError(w, http.StatusBadRequest, "update must be an update id")
			return
		}
	}
	writeJSON(w, http.StatusOK, observe.Log{Events: s.rec.Events(f)})
}

// handleControl returns the handler of one control action. A run with
// full_refresh=true is a full refresh, and needs the editor role too.
func (s *Server) handleControl(action string) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) { s.control(w, r, action) }
}

func (s *Server) control(w http.ResponseWriter, r *http.Request, action string) {
	name := r.PathValue("p")
	if _, ok := s.pipelineOr404(w, name); !ok {
		return
	}
	if action == "run" {
		// The body is settings for this run alone; dry_run and
		// full_refresh are query flags, as on PUT .../settings.
		var body config.Overrides
		if !readBody(w, r, &body) {
			return
		}
		dryRun, fullRefresh := queryFlag(r, "dry_run"), queryFlag(r, "full_refresh")
		if fullRefresh && !dryRun && !s.permit(w, r, config.RoleEditor, name, "a run with full_refresh=true") {
			return
		}
		if !body.IsZero() || dryRun {
			s.handleRunWith(w, r, body, dryRun, fullRefresh)
			return
		}
		if fullRefresh {
			action = "full-refresh"
		}
	}
	res := observe.ControlResult{OK: true, Pipeline: name, Action: action}
	var err error
	actor := schedule.By(actorOf(r))
	switch action {
	case "run":
		err = s.svc.RunNow(name, actor)
		res.Message = "queued"
	case "full-refresh":
		err = s.svc.FullRefresh(name, actor)
		res.Message = "full refresh queued for the pipeline and its downstream pipelines"
	case "pause":
		err = s.svc.Pause(name, actor)
		res.Message = "paused"
	case "resume":
		err = s.svc.Resume(name, actor)
		res.Message = "resumed"
	case "cancel":
		res.UpdateID, err = s.svc.Cancel(name, actor)
		res.Message = "canceled"
	}
	switch {
	case errors.Is(err, schedule.ErrNotRunning):
		writeError(w, http.StatusConflict, "nothing to cancel: no update is running or queued")
		return
	case errors.Is(err, schedule.ErrStopped):
		writeError(w, http.StatusServiceUnavailable, "the service is not running")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if action == "run" || action == "full-refresh" {
		if u, ok := s.rec.CurrentSummary(name); ok {
			res.UpdateID = u.ID
		}
	}
	writeJSON(w, http.StatusAccepted, res)
}

// ---- SSE ----

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	// The id the client last saw. One from another process (the server
	// restarted) cannot be replayed from: the client gets a reset. One
	// that is not an id at all is a 400.
	var after int64
	v := r.Header.Get("Last-Event-ID")
	if v == "" {
		v = r.URL.Query().Get("after")
	}
	if v != "" {
		seq, ok := s.rec.ParseMessageID(v)
		switch {
		case ok:
			after = seq
		case strings.Contains(v, "-"):
			after = math.MaxInt64 // another process: reset
		default:
			writeError(w, http.StatusBadRequest, "Last-Event-ID and after must be an event id (<instance>-<seq>)")
			return
		}
	}
	replay, complete, sub := s.rec.Subscribe(after)
	defer sub.Close()
	_ = rc.SetWriteDeadline(time.Time{})
	w.WriteHeader(http.StatusOK)
	write := func(m observe.Message) error {
		_, err := fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", s.rec.MessageID(m.Seq), m.Kind, m.Data)
		return err
	}
	if _, err := fmt.Fprint(w, "retry: 3000\n\n"); err != nil {
		return
	}
	if !complete {
		fmt.Fprintf(w, "id: %s\nevent: reset\ndata: {}\n\n", s.rec.MessageID(s.rec.Seq()))
	} else {
		for _, m := range replay {
			if write(m) != nil {
				return
			}
		}
	}
	if rc.Flush() != nil {
		return
	}
	keep := time.NewTicker(15 * time.Second)
	defer keep.Stop()
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-keep.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
		case m, ok := <-sub.C:
			if !ok {
				return // too slow: the browser reconnects and catches up
			}
			if write(m) != nil {
				return
			}
			// Send what else is queued before flushing.
			for drained := false; !drained; {
				select {
				case m, ok := <-sub.C:
					if !ok {
						rc.Flush()
						return
					}
					if write(m) != nil {
						return
					}
				default:
					drained = true
				}
			}
		}
		if rc.Flush() != nil {
			return
		}
	}
}

// ---- graph ----

// owners maps each normalized table location to its pipeline and table.
func (s *Server) owners() map[string]observe.TableRef {
	out := map[string]observe.TableRef{}
	for _, name := range s.svc.Names() {
		info, ok := s.svc.Info(name)
		if !ok {
			continue
		}
		for _, t := range info.Tables {
			if t.Location != "" {
				out[table.NormalizeLocation(t.Location)] = observe.TableRef{Pipeline: name, Table: t.Name}
			}
		}
	}
	return out
}

// lastFlows returns the flows of a pipeline's current update (if running)
// or its last one, by table.
func (s *Server) lastFlows(name string) (cur, last map[string]observe.Flow) {
	cur, last = map[string]observe.Flow{}, map[string]observe.Flow{}
	if u, ok := s.rec.Current(name); ok {
		for _, f := range u.Flows {
			cur[f.Table] = f
		}
	}
	// Each table's flow in the latest update that ran it (an update that
	// failed early, or waited, skips its tables), else in the latest one.
	hist := s.rec.History(name)
	for i := len(hist) - 1; i >= 0; i-- {
		for _, f := range hist[i].Flows {
			ran := f.State == observe.FlowCompleted || f.State == observe.FlowFailed
			if _, seen := last[f.Table]; !seen && (ran || i == 0) {
				last[f.Table] = f
			}
		}
	}
	if len(hist) > 0 {
		for _, f := range hist[len(hist)-1].Flows {
			if _, seen := last[f.Table]; !seen {
				last[f.Table] = f
			}
		}
	}
	return cur, last
}

func flowStatus(cur, last map[string]observe.Flow, table string) (status string, f observe.Flow, ok bool) {
	if c, found := cur[table]; found {
		switch c.State {
		case observe.FlowRunning:
			if c.Decision != nil && c.Decision.Kind == "recompute" || c.Recomputed {
				return "recomputing", c, true
			}
			return "running", c, true
		case observe.FlowQueued:
			return "queued", c, true
		}
	}
	if l, found := last[table]; found {
		return string(l.State), l, true
	}
	return "idle", observe.Flow{}, false
}

// graph builds a pipeline's DAG.
func (s *Server) graph(ctx context.Context, name string, info *observe.PipelineInfo) observe.Graph {
	g := observe.Graph{Nodes: []observe.GraphNode{}, Edges: []observe.GraphEdge{}}
	if info == nil {
		return g
	}
	owners := s.owners()
	cur, last := s.lastFlows(name)
	ids := map[string]string{} // input name -> node id
	readRows := map[string]int64{}
	status := map[string]observe.SourceStatus{}
	for _, st := range s.svc.Sources(name) {
		status[st.Name] = st
	}
	for _, src := range info.Sources {
		id, node := "source:"+src.Name, observe.GraphNode{Name: src.Name, Kind: observe.KindSource, Pipeline: name, Layer: "source", Status: "idle"}
		if src.TableLocation != "" {
			if o, ok := owners[table.NormalizeLocation(src.TableLocation)]; ok && o.Pipeline != name {
				id = o.Pipeline + "." + o.Table
				node = observe.GraphNode{Name: o.Table, Kind: observe.KindExternal, Pipeline: o.Pipeline, Layer: "source", Status: "idle"}
				oc, ol := s.lastFlows(o.Pipeline)
				st, f, _ := flowStatus(oc, ol, o.Table)
				node.Status, node.RowsLast, node.RowsAdded, node.RowsRemoved, node.DurationMS = st, f.Rows, f.RowsAdded, f.RowsRemoved, f.DurationMS
				if ts, ok := s.tableStats(ctx, src.TableLocation); ok {
					node.Rows = ts.Rows
				}
			}
		}
		node.ID = id
		if st, ok := status[src.Name]; ok {
			node.Backlog, node.BacklogUnit, node.Error = st.Backlog, st.BacklogUnit, st.Error
			if st.Error != "" {
				node.Status = "failed"
			}
		}
		ids["source:"+src.Name] = id
		if !slices.ContainsFunc(g.Nodes, func(n observe.GraphNode) bool { return n.ID == id }) {
			g.Nodes = append(g.Nodes, node)
		}
	}
	for _, t := range info.Tables {
		st, f, _ := flowStatus(cur, last, t.Name)
		node := observe.GraphNode{ID: t.Name, Name: t.Name, Kind: t.Kind, Pipeline: name, Layer: t.Layer, Status: st,
			RowsLast: f.Rows, RowsAdded: f.RowsAdded, RowsRemoved: f.RowsRemoved, DurationMS: f.DurationMS, Decision: f.Decision}
		if t.Location != "" {
			if st, ok := s.tableStats(ctx, t.Location); ok {
				node.Rows = st.Rows
			}
		}
		g.Nodes = append(g.Nodes, node)
		ids[t.Name] = t.Name
		readRows[t.Name] = f.RowsRead
	}
	for _, t := range info.Tables {
		_, f, _ := flowStatus(cur, last, t.Name)
		for _, in := range t.Inputs {
			from, ok := ids[in]
			if !ok {
				continue
			}
			rows := f.RowsRead
			if _, isTable := readRows[in]; isTable {
				_, uf, _ := flowStatus(cur, last, in)
				rows = uf.Rows
			}
			g.Edges = append(g.Edges, observe.GraphEdge{From: from, To: t.Name, Rows: rows})
		}
	}
	return g
}

// links returns the table reads between pipelines.
func (s *Server) links() []observe.Link {
	owners := s.owners()
	out := []observe.Link{}
	for _, name := range s.svc.Names() {
		info, ok := s.svc.Info(name)
		if !ok {
			continue
		}
		for _, src := range info.Sources {
			if src.TableLocation == "" {
				continue
			}
			o, ok := owners[table.NormalizeLocation(src.TableLocation)]
			if !ok || o.Pipeline == name {
				continue
			}
			oc, ol := s.lastFlows(o.Pipeline)
			_, f, _ := flowStatus(oc, ol, o.Table)
			out = append(out, observe.Link{From: o, To: observe.TableRef{Pipeline: name, Table: src.Name}, Rows: f.Rows})
		}
	}
	return out
}

// background returns a context for reads that should not depend on the
// request beyond a timeout.
func background(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 30*time.Second)
}
