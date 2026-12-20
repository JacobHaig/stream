package server

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// tableOr404 returns the description of a table of a pipeline.
func (s *Server) tableOr404(w http.ResponseWriter, r *http.Request) (*observe.TableInfo, string, bool) {
	p, t := r.PathValue("p"), r.PathValue("t")
	info, ok := s.svc.Info(p)
	if !ok {
		writeError(w, http.StatusNotFound, "no pipeline "+strconv.Quote(p))
		return nil, "", false
	}
	ti := info.Table(t)
	if ti == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("pipeline %s has no table %s", p, strconv.Quote(t)))
		return nil, "", false
	}
	return ti, p, true
}

// sameOperators reports whether two operator lists are the same plan.
func sameOperators(a, b []observe.Operator) bool {
	return slices.EqualFunc(a, b, func(x, y observe.Operator) bool {
		return x.ID == y.ID && x.Kind == y.Kind && x.Expr == y.Expr
	})
}

func (s *Server) handleTable(w http.ResponseWriter, r *http.Request) {
	ti, p, ok := s.tableOr404(w, r)
	if !ok {
		return
	}
	ctx, cancel := background(r)
	defer cancel()
	// Recompile for the current plan and schema when the description has
	// no plan yet (the pipeline waited for input when it was added).
	if ti.Explain == nil {
		if info, err := s.svc.Redescribe(ctx, p); err == nil && info.Table(ti.Name) != nil {
			ti = info.Table(ti.Name)
		}
	}
	out := observe.Table{Pipeline: p, Name: ti.Name, Kind: ti.Kind, Layer: ti.Layer, Location: ti.Location,
		Schema: observe.Columns(ti.Schema), SchemaHistory: []observe.SchemaVersion{}, Versions: []observe.TableVersion{},
		SQL: ti.Definition, Plan: observe.PlanText(ti.Explain), Operators: observe.Operators(ti.Explain),
		Fingerprint: ti.Fingerprint, Properties: ti.Properties, Upstream: []string{}, Decisions: []observe.Decision{},
		History: []observe.TableFlowPoint{}, Tags: []observe.TableTag{}, Key: ti.Key, KeySource: ti.KeySource,
		Watermarks: []observe.WatermarkView{}, Checks: s.rec.TableChecks(p, ti.Name, 20)}
	if out.Key == nil {
		out.Key = []string{}
	}
	if out.Operators == nil {
		out.Operators = []observe.Operator{}
	}
	owners := s.owners()
	info, _ := s.svc.Info(p)
	for _, in := range ti.Inputs {
		name := in
		if src := info.Source(trimSource(in)); src != nil && src.TableLocation != "" {
			if o, ok := owners[table.NormalizeLocation(src.TableLocation)]; ok && o.Pipeline != p {
				name = o.Pipeline + "." + o.Table
			}
		}
		out.Upstream = append(out.Upstream, name)
	}

	// Updates by epoch, for the versions and schema history.
	hist := s.rec.History(p)
	epochs := map[uint64]*observe.Update{}
	var elided []*observe.Update // updates with epochs left out of their list
	flowOf := map[int64]observe.Flow{}
	for _, u := range hist {
		for _, e := range u.Epochs {
			epochs[e] = u
		}
		if u.EpochsElided > 0 {
			elided = append(elided, u)
		}
		for _, f := range u.Flows {
			if f.Table != ti.Name {
				continue
			}
			flowOf[u.ID] = f
			if f.Decision != nil && f.Decision.Kind != "" {
				d := *f.Decision
				d.UpdateID, d.Time = u.ID, u.Started
				out.Decisions = append(out.Decisions, d)
			}
			if u.Ended != nil && (f.State == observe.FlowCompleted || f.State == observe.FlowFailed) {
				out.History = append(out.History, observe.TableFlowPoint{UpdateID: u.ID, Time: *u.Ended, State: f.State,
					Rows: f.Rows, RowsAdded: f.RowsAdded, RowsRemoved: f.RowsRemoved, DurationMS: f.DurationMS,
					Decision: decisionKind(f.Decision), Recomputed: f.Recomputed, Expectations: f.Expectations})
			}
		}
	}
	byEpoch := func(e uint64) *observe.Update {
		if u := epochs[e]; u != nil {
			return u
		}
		for _, u := range elided {
			if u.FirstEpoch <= e && e <= u.LastEpoch {
				return u
			}
		}
		return nil
	}
	slices.Reverse(out.Decisions)
	// The plan's operators with the rows and times of the last update that
	// ran the table, when its plan is the current one.
	for i := len(hist) - 1; i >= 0; i-- {
		f, ok := flowOf[hist[i].ID]
		if !ok || f.State != observe.FlowCompleted || len(f.Stages) == 0 {
			continue
		}
		if sameOperators(f.Operators, out.Operators) {
			out.Operators = f.Operators
			out.OperatorsUpdate = strconv.FormatInt(hist[i].ID, 10)
		}
		break
	}
	if n := len(out.History) - 50; n > 0 {
		out.History = out.History[n:]
	}

	out.Maintenance = observe.MaintenanceOf(ctx, ti.Location, ti.Properties)
	out.DeltaCopy = observe.DeltaCopyOf(ctx, ti.Location, ti.Properties)
	out.Watermarks = watermarkViews(ctx, p, info, ti)

	stats, commits, err := observe.TableSize(ctx, ti.Location)
	if err != nil {
		out.Error = err.Error()
		writeJSON(w, http.StatusOK, tableAnswer{Table: out, Quality: s.tableQuality(p, ti.Name)})
		return
	}
	out.Stats = stats
	if mark, commit, found := table.WatermarkOf(commits); found {
		out.Watermark = &observe.TableWatermark{Column: mark.Column, Time: mark.Time(), Version: commit.Version,
			Pipeline: commit.Writer.Pipeline}
	}
	tagged := map[int64][]string{}
	if tags, err := table.Tags(ctx, ti.Location); err == nil {
		out.Tags = tagsOf(tags)
		for _, tag := range tags {
			tagged[tag.Version] = append(tagged[tag.Version], tag.Name)
		}
	}
	for i := len(commits) - 1; i >= 0 && len(out.Versions) < 100; i-- {
		c := commits[i]
		tv := observe.TableVersion{Version: c.Version, Time: c.Timestamp, Operation: "WRITE", Epoch: c.Epoch,
			Files: len(c.Adds), FilesRemoved: len(c.Removes), DataChange: c.DataChange, Tags: tagged[c.Version]}
		switch {
		case c.Operation != "":
			tv.Operation = strings.ToUpper(c.Operation)
		case c.Writer == nil:
			tv.Operation = "COMPACT"
		case c.Checkpoint:
			tv.Operation = "CHECKPOINT"
		}
		if c.Writer != nil {
			tv.Writer = c.Writer.String()
			if c.Writer.Pipeline == p {
				if u := byEpoch(c.Epoch); u != nil {
					tv.UpdateID = u.ID
				}
			}
		}
		tv.Rows, tv.RowsAdded, tv.RowsRemoved = c.Rows, c.RowsAdded, c.RowsRemoved
		if c.Watermark != nil {
			marked := c.Watermark.Time()
			tv.Watermark = &marked
		}
		for _, a := range c.Adds {
			tv.Bytes += a.Bytes
		}
		out.Versions = append(out.Versions, tv)
	}
	if sh, err := table.SchemaHistory(ctx, ti.Location); err == nil {
		for _, e := range sh {
			sv := observe.SchemaVersion{Version: e.SchemaVersion, TableVersion: e.Version, Time: e.Timestamp,
				Columns: observe.Columns(e.Schema), Changes: []string{}}
			for _, ch := range e.Changes {
				sv.Changes = append(sv.Changes, ch.String())
			}
			if e.SchemaVersion == 1 {
				sv.Changes = []string{"initial schema: " + joinNames(sv.Columns)}
			}
			if i := slices.IndexFunc(commits, func(c table.Commit) bool { return c.Version == e.Version }); i >= 0 && commits[i].Writer != nil {
				if u := byEpoch(commits[i].Epoch); u != nil && commits[i].Writer.Pipeline == p {
					sv.UpdateID = u.ID
				}
			}
			out.SchemaHistory = append(out.SchemaHistory, sv)
		}
		// The stored schema is newer than the compiled one when columns
		// arrived at run time (a live star).
		if len(sh) > 0 {
			out.Schema = observe.Columns(sh[len(sh)-1].Schema)
		}
	}
	writeJSON(w, http.StatusOK, tableAnswer{Table: out, Quality: s.tableQuality(p, ti.Name)})
}

// watermarkViews lists the watermarks that reach a table of pipeline p,
// each with the pipeline that declares it and its value as the declaring
// table's latest commit records it. A table that cannot be read leaves
// the value out.
func watermarkViews(ctx context.Context, pipeline string, info *observe.PipelineInfo, described *observe.TableInfo) []observe.WatermarkView {
	views := []observe.WatermarkView{}
	for _, source := range described.Watermarks {
		view := observe.WatermarkView{Name: source.Name, Table: source.Table, Column: source.Column,
			Pipeline: cmp.Or(source.Pipeline, pipeline), Source: source.Source}
		location := ""
		if source.Source != "" {
			if src := info.Source(source.Source); src != nil {
				location = src.TableLocation
			}
		} else if declaring := info.Table(source.Table); declaring != nil {
			location = declaring.Location
		}
		if location != "" {
			if mark, commit, found, err := table.LatestWatermark(ctx, location); err == nil && found {
				marked := mark.Time()
				view.Time, view.Version = &marked, commit.Version
			}
		}
		views = append(views, view)
	}
	return views
}

func trimSource(in string) string {
	if len(in) > 7 && in[:7] == "source:" {
		return in[7:]
	}
	return ""
}

func decisionKind(d *observe.Decision) string {
	if d == nil {
		return ""
	}
	return d.Kind
}

func joinNames(cols []observe.Column) string {
	out := ""
	for i, c := range cols {
		if i > 0 {
			out += ", "
		}
		out += c.Name
	}
	return out
}

func (s *Server) handlePreview(w http.ResponseWriter, r *http.Request) {
	ti, p, ok := s.tableOr404(w, r)
	if !ok {
		return
	}
	limit, err := intParam(r, "limit", 100, 1000)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := background(r)
	defer cancel()
	// One read of one version: the rows, version and total agree, and an
	// append-only table is read only up to the limit.
	snapshot, err := table.Read(ctx, ti.Location, table.Limit(limit))
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "cannot preview "+ti.Name+": "+err.Error())
		return
	}
	out := observe.Preview{Pipeline: p, Table: ti.Name, Version: snapshot.Version, Columns: observe.Columns(snapshot.Schema),
		Rows: [][]any{}, Limit: limit}
	width := snapshot.Schema.Len()
	var buf []byte
	out.Total = snapshot.Total
	for rw, weight := range snapshot.Rows.Rows() {
		for n := int64(0); n < weight && len(out.Rows) < limit; n++ {
			cells := make([]any, width)
			for i := range width {
				buf = rw.Get(i).AppendJSON(buf[:0])
				cells[i] = json.RawMessage(slices.Clone(buf))
			}
			out.Rows = append(out.Rows, cells)
		}
	}
	out.Truncated = out.Total > int64(len(out.Rows))
	writeJSON(w, http.StatusOK, out)
}
