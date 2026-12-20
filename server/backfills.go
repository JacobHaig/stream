package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// Backfills: one update per value of a parameter (ADR-0031). See API.md,
// "Backfills", and plans/development/2026-12-19-backfills.md.

// maxBackfillValues is the most values one backfill may have.
const maxBackfillValues = 1000

// backfillBody is the body of POST /api/pipelines/{p}/backfills.
type backfillBody struct {
	Parameter string   `json:"parameter"`
	Values    []string `json:"values,omitempty"`
	From      string   `json:"from,omitempty"`
	Until     string   `json:"to,omitempty"`
	Step      string   `json:"step,omitempty"`
	Reason    string   `json:"reason,omitempty"`
	DryRun    bool     `json:"dry_run,omitempty"`
}

// backfillSourceView is a source a value reads its own input from.
type backfillSourceView struct {
	Source  string `json:"source"`
	Reads   string `json:"reads"`
	ReadsAs string `json:"as"`
}

// backfillPlanView is what one value would do.
type backfillPlanView struct {
	Value   string               `json:"value"`
	Sources []backfillSourceView `json:"sources"`
	Changes []tableChangeView    `json:"changes"`
	Refused string               `json:"refused,omitempty"`
}

// backfillResponse is the answer of POST .../backfills.
type backfillResponse struct {
	DryRun   bool               `json:"dry_run"`
	Plan     []backfillPlanView `json:"plan"`
	Backfill *observe.Backfill  `json:"backfill,omitempty"`
	Message  string             `json:"message,omitempty"`
	// Error is the message again when the start is refused, as every
	// refusal of the API has one.
	Error string `json:"error,omitempty"`
}

// backfillList is the answer of GET .../backfills.
type backfillList struct {
	Pipeline  string             `json:"pipeline"`
	Backfills []observe.Backfill `json:"backfills"`
}

// newDataDecision is the decision the API shows for a table that a
// backfill value adds rows to: the engine's decision is unchanged.
const newDataDecision = "new_data"

// backfillRoutes registers the backfill API; routeAccess gives each
// route its role (viewer to read, editor to start, cancel and resume).
func (srv *Server) backfillRoutes(api func(pattern string, handler func(http.ResponseWriter, *http.Request))) {
	api("GET /api/pipelines/{p}/backfills", srv.handleBackfills)
	api("GET /api/pipelines/{p}/backfills/{id}", srv.handleBackfill)
	api("POST /api/pipelines/{p}/backfills", srv.handleBackfillStart)
	api("POST /api/pipelines/{p}/backfills/{id}/cancel", srv.handleBackfillCancel)
	api("POST /api/pipelines/{p}/backfills/{id}/resume", srv.handleBackfillResume)
}

func (srv *Server) handleBackfills(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	backfills, err := srv.backfills.list(request.Context(), name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, backfillList{Pipeline: name, Backfills: backfills})
}

// backfillOr404 returns the backfill the path names, or answers.
func (srv *Server) backfillOr404(writer http.ResponseWriter, request *http.Request) (observe.Backfill, bool) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return observe.Backfill{}, false
	}
	backfillID, err := strconv.ParseInt(request.PathValue("id"), 10, 64)
	if err != nil {
		writeError(writer, http.StatusBadRequest, "a backfill id is a number")
		return observe.Backfill{}, false
	}
	backfill, found, err := srv.backfills.get(request.Context(), name, backfillID)
	switch {
	case err != nil:
		writeError(writer, http.StatusInternalServerError, err.Error())
	case !found:
		writeError(writer, http.StatusNotFound, fmt.Sprintf("pipeline %s has no backfill %d", name, backfillID))
	}
	return backfill, err == nil && found
}

func (srv *Server) handleBackfill(writer http.ResponseWriter, request *http.Request) {
	if backfill, found := srv.backfillOr404(writer, request); found {
		writeJSON(writer, http.StatusOK, backfill)
	}
}

func (srv *Server) handleBackfillCancel(writer http.ResponseWriter, request *http.Request) {
	backfill, found := srv.backfillOr404(writer, request)
	if !found {
		return
	}
	if err := srv.svc.CancelBackfill(backfill.Pipeline, backfill.Number); err != nil {
		writeError(writer, http.StatusConflict, fmt.Sprintf("backfill %d is not running", backfill.Number))
		return
	}
	srv.rec.ActionEvent(backfill.Pipeline, actorOf(request), "backfill_canceled", "info", fmt.Sprintf("backfill %d canceled", backfill.Number))
	backfill, _, _ = srv.backfills.get(request.Context(), backfill.Pipeline, backfill.Number)
	writeJSON(writer, http.StatusAccepted, backfill)
}

func (srv *Server) handleBackfillResume(writer http.ResponseWriter, request *http.Request) {
	backfill, found := srv.backfillOr404(writer, request)
	if !found {
		return
	}
	if backfill.State != observe.BackfillInterrupted && backfill.State != observe.BackfillFailed && backfill.State != observe.BackfillCanceled {
		writeError(writer, http.StatusConflict, fmt.Sprintf("backfill %d is %s; only an interrupted, failed or canceled backfill can be resumed", backfill.Number, backfill.State))
		return
	}
	declared := srv.backfillable(writer, backfill.Pipeline)
	if declared == nil {
		return
	}
	for index := range backfill.Values {
		if backfill.Values[index].State != observe.ValueCompleted {
			backfill.Values[index] = observe.BackfillValue{Value: backfill.Values[index].Value, State: observe.ValuePending}
		}
	}
	backfill.Ended, backfill.Error = nil, ""
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	if !srv.startBackfill(writer, request, backfill) {
		return
	}
	srv.rec.ActionEvent(backfill.Pipeline, actorOf(request), "backfill_resumed", "info", fmt.Sprintf("backfill %d resumed", backfill.Number))
	backfill, _, _ = srv.backfills.get(request.Context(), backfill.Pipeline, backfill.Number)
	writeJSON(writer, http.StatusAccepted, backfillResponse{Plan: []backfillPlanView{}, Backfill: &backfill, Message: "resumed"})
}

// backfillable returns the declaration of a pipeline a backfill can run
// on, or answers why not.
func (srv *Server) backfillable(writer http.ResponseWriter, name string) *config.Pipeline {
	if srv.refuseSkipped(writer, name) {
		return nil
	}
	if _, found := srv.pipelineOr404(writer, name); !found {
		return nil
	}
	_, declared := srv.declared(name)
	if declared == nil {
		writeError(writer, http.StatusConflict, "pipeline "+name+" is built in Go: a backfill needs a SQL pipeline of stream.yaml, whose parameters it sets")
		return nil
	}
	return declared
}

func (srv *Server) handleBackfillStart(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	declared := srv.backfillable(writer, name)
	if declared == nil {
		return
	}
	var body backfillBody
	if !readBody(writer, request, &body) {
		return
	}
	reason, accepted := srv.reasonOf(writer, body.Reason)
	if !accepted {
		return
	}
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	kind, err := srv.backfillParameter(name, declared, body.Parameter)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	values, err := backfillValues(kind, body)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if srv.pending[name] != nil {
		writeError(writer, http.StatusConflict, "a settings change of "+name+" waits for the pipeline to be idle; start the backfill once it applies")
		return
	}
	if running, busy := srv.svc.RunningBackfill(name); busy {
		writeError(writer, http.StatusConflict, fmt.Sprintf("pipeline %s runs backfill %d; wait for it to end or cancel it", name, running))
		return
	}
	response := backfillResponse{DryRun: body.DryRun, Plan: []backfillPlanView{}}
	var refused []string
	for _, value := range values {
		_, view, _, err := srv.planBackfillValue(request.Context(), name, body.Parameter, value, "plan")
		if err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		if view.Refused != "" {
			refused = append(refused, value+": "+view.Refused)
		}
		response.Plan = append(response.Plan, view)
	}
	if len(refused) > 0 {
		response.Message = "refused: " + strings.Join(refused, "; ")
	}
	if body.DryRun {
		writeJSON(writer, http.StatusOK, response)
		return
	}
	if len(refused) > 0 {
		response.Error = response.Message
		writeJSON(writer, http.StatusConflict, response)
		return
	}
	backfillID, err := srv.backfills.nextID(request.Context(), name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	backfill := observe.Backfill{Number: backfillID, Pipeline: name, Parameter: body.Parameter, State: observe.BackfillRunning,
		Actor: actorOf(request), Reason: reason, Created: time.Now().UTC(), Values: []observe.BackfillValue{}}
	for _, value := range values {
		backfill.Values = append(backfill.Values, observe.BackfillValue{Value: value, State: observe.ValuePending})
	}
	if !srv.startBackfill(writer, request, backfill) {
		return
	}
	srv.rec.ActionEvent(name, actorOf(request), "backfill_started", "info",
		fmt.Sprintf("backfill %d of %s: %d values", backfillID, body.Parameter, len(values)))
	stored, _, _ := srv.backfills.get(request.Context(), name, backfillID)
	response.Backfill = &stored
	response.Message = "started"
	writeJSON(writer, http.StatusAccepted, response)
}

// startBackfill saves a backfill and starts it (with settingsMu held), or
// answers why it cannot start.
func (srv *Server) startBackfill(writer http.ResponseWriter, request *http.Request, backfill observe.Backfill) bool {
	backfill.State = observe.BackfillRunning
	if err := srv.backfills.put(request.Context(), backfill); err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return false
	}
	saveCtx := srv.withOpener(context.Background())
	report := func(changed observe.Backfill) {
		if err := srv.backfills.put(saveCtx, changed); err != nil {
			srv.cfg.log.Warn("server: save a backfill", "pipeline", changed.Pipeline, "backfill", changed.Number, "error", err)
		}
	}
	step := func(ctx context.Context, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
		return srv.backfillStep(ctx, backfill, index, value)
	}
	err := srv.svc.StartBackfill(backfill, step, report)
	if err == nil {
		return true
	}
	backfill.State, backfill.Error = observe.BackfillFailed, err.Error()
	ended := time.Now().UTC()
	backfill.Ended = &ended
	_ = srv.backfills.put(request.Context(), backfill)
	switch {
	case errors.Is(err, schedule.ErrStopped):
		writeError(writer, http.StatusServiceUnavailable, "the service is not running")
	default:
		writeError(writer, http.StatusConflict, err.Error())
	}
	return false
}

// backfillStep builds the run of one value when its turn comes, from the
// settings in effect then.
func (srv *Server) backfillStep(ctx context.Context, backfill observe.Backfill, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	key := fmt.Sprintf("backfill %d value %d", backfill.Number, index+1)
	candidate, view, record, err := srv.planBackfillValue(ctx, backfill.Pipeline, backfill.Parameter, value, key)
	if err != nil {
		return schedule.RunOptions{}, nil, err
	}
	if view.Refused != "" {
		return schedule.RunOptions{}, nil, errors.New(view.Refused)
	}
	hash, _, err := record.hash()
	if err != nil {
		return schedule.RunOptions{}, nil, err
	}
	if _, err := srv.settings.putRecord(ctx, record); err != nil {
		return schedule.RunOptions{}, nil, err
	}
	reason := fmt.Sprintf("backfill %d: %s=%s (%d of %d)", backfill.Number, backfill.Parameter, value, index+1, len(backfill.Values))
	return schedule.RunOptions{Reason: reason, Settings: hash, Actor: backfill.Actor},
		func() (engine.Pipeline, error) { return candidate, nil }, nil
}

// backfillParameter checks the parameter a backfill varies and returns
// its type.
func (srv *Server) backfillParameter(name string, declared *config.Pipeline, parameter string) (config.ParameterType, error) {
	if parameter == "" {
		return "", errors.New("parameter: name the parameter the backfill varies")
	}
	if !slices.Contains(srv.referencedParameters(declared), parameter) {
		return "", fmt.Errorf("parameter: no SQL file of %s uses {{%s}}", name, parameter)
	}
	source, _ := srv.declared(name)
	spec, err := sqlproject.SpecOf(source, declared, srv.settings.get(name))
	if err != nil {
		return "", err
	}
	kind := spec.ParameterTypes[parameter]
	if kind == "" {
		kind = config.TypeString
	}
	if kind == config.TypeIdentifier {
		return "", fmt.Errorf("parameter: %s is an identifier, which changes the shape of the query; a backfill varies a value", parameter)
	}
	return kind, nil
}

// backfillValues returns the values a body asks for, each checked against
// the parameter's type.
func backfillValues(kind config.ParameterType, body backfillBody) ([]string, error) {
	var values []string
	switch {
	case len(body.Values) > 0 && (body.From != "" || body.Until != ""):
		return nil, errors.New("give values, or from and to, not both")
	case len(body.Values) > 0:
		values = body.Values
	case body.From != "" && body.Until != "":
		var err error
		if values, err = rangeValues(kind, body.From, body.Until, body.Step); err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("give values, or from and to")
	}
	if len(values) > maxBackfillValues {
		return nil, fmt.Errorf("a backfill has at most %d values, not %d", maxBackfillValues, len(values))
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if _, isSecret := config.SecretReference(value); isSecret {
			return nil, errors.New("values: a backfill value cannot be a secret reference")
		}
		checked, err := kind.Check(value)
		if err != nil {
			return nil, fmt.Errorf("values: %w", err)
		}
		if seen[checked] {
			return nil, fmt.Errorf("values: %s is given twice", checked)
		}
		seen[checked] = true
		out = append(out, checked)
	}
	return out, nil
}

// rangeValues returns the values from..to, both ends included: days for a
// date, a duration for a timestamp, a number for an int.
func rangeValues(kind config.ParameterType, from, until, step string) ([]string, error) {
	var values []string
	add := func(value string) error {
		values = append(values, value)
		if len(values) > maxBackfillValues {
			return fmt.Errorf("the range has more than %d values", maxBackfillValues)
		}
		return nil
	}
	switch kind {
	case config.TypeDate:
		days := 1
		if step != "" {
			count, err := strconv.Atoi(strings.TrimSuffix(step, "d"))
			if err != nil || count <= 0 {
				return nil, fmt.Errorf("step: %q is not a number of days, such as 1 or 7d", step)
			}
			days = count
		}
		first, err := time.Parse(time.DateOnly, from)
		if err != nil {
			return nil, fmt.Errorf("from: %q is not a date: want YYYY-MM-DD", from)
		}
		last, err := time.Parse(time.DateOnly, until)
		if err != nil {
			return nil, fmt.Errorf("to: %q is not a date: want YYYY-MM-DD", until)
		}
		for day := first; !day.After(last); day = day.AddDate(0, 0, days) {
			if err := add(day.Format(time.DateOnly)); err != nil {
				return nil, err
			}
		}
	case config.TypeTimestamp:
		every, err := time.ParseDuration(step)
		if err != nil || every <= 0 {
			return nil, fmt.Errorf("step: a range of timestamps needs a positive duration, such as 1h, not %q", step)
		}
		first, err := time.Parse(time.RFC3339, from)
		if err != nil {
			return nil, fmt.Errorf("from: %q is not a timestamp: want RFC 3339, such as 2026-12-01T00:00:00Z", from)
		}
		last, err := time.Parse(time.RFC3339, until)
		if err != nil {
			return nil, fmt.Errorf("to: %q is not a timestamp: want RFC 3339, such as 2026-12-01T00:00:00Z", until)
		}
		for moment := first.UTC(); !moment.After(last); moment = moment.Add(every) {
			if err := add(moment.Format(time.RFC3339)); err != nil {
				return nil, err
			}
		}
	case config.TypeInt:
		increment := int64(1)
		if step != "" {
			parsed, err := strconv.ParseInt(step, 10, 64)
			if err != nil || parsed <= 0 {
				return nil, fmt.Errorf("step: %q is not a positive whole number", step)
			}
			increment = parsed
		}
		first, err := strconv.ParseInt(from, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("from: %q is not an int", from)
		}
		last, err := strconv.ParseInt(until, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("to: %q is not an int", until)
		}
		for number := first; number <= last; number += increment {
			if err := add(strconv.FormatInt(number, 10)); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("a range needs a date, timestamp or int parameter; give a %s parameter's values as a list", kind)
	}
	if len(values) == 0 {
		return nil, errors.New("the range is empty: from is after to")
	}
	return values, nil
}

// placeOf says where a source reads.
func placeOf(source *observe.SourceInfo) string {
	return source.Kind + " " + source.Path + " " + source.TableLocation
}

// backfillSourceName is the name a backfill reads a place under: the same
// place always gets the same name, so its progress is kept from one
// backfill to the next (ADR-0031).
func backfillSourceName(source *observe.SourceInfo) string {
	sum := sha256.Sum256([]byte(placeOf(source)))
	return source.Name + "__backfill_" + hex.EncodeToString(sum[:6])
}

// planBackfillValue builds the backfill definition of one value and plans
// it: the sources it reads under names of their own, and the decision of
// each table. A value the backfill cannot run has Refused set; an error is
// a bad value. Call it with settingsMu held.
func (srv *Server) planBackfillValue(ctx context.Context, name, parameter, value, key string) (*sqlproject.Pipeline, backfillPlanView, settingsRecord, error) {
	view := backfillPlanView{Value: value, Sources: []backfillSourceView{}, Changes: []tableChangeView{}}
	refuse := func(reason string) (*sqlproject.Pipeline, backfillPlanView, settingsRecord, error) {
		view.Refused = reason
		return nil, view, settingsRecord{}, nil
	}
	source, declared := srv.declared(name)
	saved := srv.settings.get(name)
	layer := config.Overrides{Parameters: map[string]string{parameter: value}}
	base, err := sqlproject.SpecOf(source, declared, saved)
	if err != nil {
		return nil, view, settingsRecord{}, err
	}
	run, err := sqlproject.SpecOf(source, declared, saved, layer)
	if err != nil {
		return nil, view, settingsRecord{}, err
	}
	own, err := srv.buildPipeline(name, base)
	if err != nil {
		return refuse(err.Error())
	}
	candidate, err := srv.buildPipeline(name, run)
	if err != nil {
		return refuse(err.Error())
	}
	ownInfo, err := observe.Describe(ctx, own)
	if err != nil {
		return refuse(err.Error())
	}
	runInfo, err := observe.Describe(ctx, candidate)
	if err != nil {
		return refuse(err.Error())
	}
	places := map[string]string{}
	for _, one := range ownInfo.Sources {
		places[one.Name] = placeOf(one)
	}
	renamed := map[string]string{}
	for _, one := range runInfo.Sources {
		place, found := places[one.Name]
		switch {
		case !found:
			return refuse(fmt.Sprintf("with %s=%s the pipeline reads a source it does not have (%s); a backfill reads the pipeline's own sources", parameter, value, one.Name))
		case place != placeOf(one):
			renamed[one.Name] = backfillSourceName(one)
			view.Sources = append(view.Sources, backfillSourceView{Source: one.Name, Reads: one.Path, ReadsAs: renamed[one.Name]})
		}
	}
	if len(renamed) == 0 {
		return refuse(fmt.Sprintf("with %s=%s every source reads the same place as the pipeline's own, so the backfill would read nothing; to compute the tables again with another value, change the pipeline's settings", parameter, value))
	}
	run.Options = []stream.PipelineOption{stream.Backfill(key, renamed)}
	if candidate, err = srv.buildPipeline(name, run); err != nil {
		return refuse(err.Error())
	}
	program, err := compile(ctx, candidate)
	if err != nil {
		return refuse(err.Error())
	}
	changes, err := engine.PlanBackfill(ctx, srv.svc.Checkpoints(), name, program)
	if err != nil {
		return refuse(err.Error())
	}
	reads := map[string]bool{}
	for _, readsAs := range renamed {
		reads[readsAs] = true
	}
	fed := map[string]bool{}
	for _, table := range program.Tables() {
		fed[table.Name] = slices.ContainsFunc(table.Inputs, func(input string) bool { return reads[input] || fed[input] })
	}
	var refused []string
	for _, change := range changes {
		decision := tableChangeView{Table: change.Table, Decision: string(change.Decision), Reason: change.Reason}
		switch {
		case change.Decision != engine.DecisionUnchanged:
			refused = append(refused, fmt.Sprintf("table %s: %s (%s)", change.Table, change.Decision, change.Reason))
		case fed[change.Table]:
			decision.Decision, decision.Reason = newDataDecision, fmt.Sprintf("adds the rows of %s=%s as new data", parameter, value)
		default:
			decision.Reason = "the value's input does not reach it"
		}
		view.Changes = append(view.Changes, decision)
	}
	if len(refused) > 0 {
		return refuse("a backfill must leave every table as the pipeline defines it, but " + strings.Join(refused, "; "))
	}
	record, err := srv.recordOf(name, saved, layer)
	if err != nil {
		return nil, view, settingsRecord{}, err
	}
	return candidate, view, record, nil
}
