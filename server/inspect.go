package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// The data inspector: real rows at any node of a pipeline.
//
// Four sources of rows, one response shape (inspect.Rows), so the panel
// that shows them is one panel and not four:
//
//	preview    a draft run over a bounded prefix of its sources, nothing written
//	tap        an epoch of a pipeline that is running now
//	recorded   an epoch a watched pipeline remembers
//	committed  the stored contents of a table
//
// Taps are off unless someone is watching. The live stream below is the
// only thing that turns them on, and closing it turns them off again.

// maxInspectRows is the most rows one response may hold.
const maxInspectRows = engine.MaxTapRows

// inspectRoutes registers the inspector's endpoints.
func (srv *Server) inspectRoutes(mux *http.ServeMux, api func(string, func(http.ResponseWriter, *http.Request))) {
	api("GET /api/inspect/{p}/nodes", srv.handleInspectNodes)
	api("GET /api/inspect/{p}/nodes/{node}/rows", srv.handleInspectRows)
	api("GET /api/inspect/{p}/nodes/{node}/compare", srv.handleInspectCompare)
	api("GET /api/inspect/{p}/nodes/{node}/profile", srv.handleInspectProfile)
	api("GET /api/inspect/{p}/tap", srv.handleInspectTap)
	mux.Handle("POST /api/inspect/{p}/preview", srv.guard(sameOrigin(http.HandlerFunc(srv.handleInspectPreview)), false))
}

// sameOrigin refuses a POST from another origin. A preview writes nothing,
// so it is not a control action and a read-only server still answers it,
// but it costs a read and must not be startable from another page.
func sameOrigin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if origin := request.Header.Get("Origin"); origin != "" {
			parsed, err := url.Parse(origin)
			if err != nil || parsed.Host != request.Host {
				writeError(writer, http.StatusForbidden, "requests from another origin are refused")
				return
			}
		}
		next.ServeHTTP(writer, request)
	})
}

// Taps returns the tap set the server's engines publish to. A test or an
// embedding program can watch a pipeline through it without the HTTP API.
func (srv *Server) Taps() *engine.Taps { return srv.taps }

// ---- the graph ----

// nodeList is GET /api/inspect/{p}/nodes: what the panel needs to choose a
// node, and which epochs it can still show.
type nodeList struct {
	Pipeline string             `json:"pipeline"`
	Nodes    []inspect.NodeInfo `json:"nodes"`
	// Watching says someone is watching this pipeline, so its epochs are
	// being remembered. Nobody watching means no history: taps cost
	// nothing when no panel is open.
	Watching bool `json:"watching"`
	// Epochs are the epochs the pipeline remembers, oldest first.
	Epochs []epochRef `json:"epochs"`
	// Error says why the node list is empty: a pipeline that does not
	// compile still has a tap history to show.
	Error string `json:"error,omitempty"`
}

// epochRef names one remembered epoch.
type epochRef struct {
	Epoch uint64    `json:"epoch"`
	Run   string    `json:"run,omitempty"`
	Time  time.Time `json:"time"`
	Nodes int       `json:"nodes"`
}

func (srv *Server) handleInspectNodes(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, exists := srv.pipelineOr404(writer, name); !exists {
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	out := nodeList{Pipeline: name, Nodes: []inspect.NodeInfo{}, Watching: srv.taps.Watching(name), Epochs: []epochRef{}}
	for _, frame := range srv.taps.History(name, 0) {
		out.Epochs = append(out.Epochs, epochRef{Epoch: frame.Epoch, Run: srv.runOfEpoch(name, frame.Epoch),
			Time: frame.Time, Nodes: len(frame.Nodes)})
	}
	definition, err := srv.planOf(name)
	if err != nil {
		out.Error = err.Error()
		writeJSON(writer, http.StatusOK, out)
		return
	}
	nodes, err := inspect.Graph(ctx, definition)
	if err != nil {
		out.Error = err.Error()
		writeJSON(writer, http.StatusOK, out)
		return
	}
	out.Nodes = nodes
	writeJSON(writer, http.StatusOK, out)
}

// ---- rows ----

func (srv *Server) handleInspectRows(writer http.ResponseWriter, request *http.Request) {
	ask, exists := srv.readAsk(writer, request)
	if !exists {
		return
	}
	switch ask.source {
	case inspect.FromPreview:
		report, err := srv.preview(request, ask)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
		step := report.Step(ask.node)
		if step == nil {
			writeError(writer, http.StatusNotFound, ask.noSuchNode())
			return
		}
		writeJSON(writer, http.StatusOK, previewRows(report, step, ask))
	case inspect.FromCommitted:
		rows, err := srv.committedRows(request, ask)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
		writeJSON(writer, http.StatusOK, rows)
	default:
		frame, found := srv.frame(ask)
		if !found {
			writeJSON(writer, http.StatusOK, ask.nothingYet())
			return
		}
		node, exists := frameNode(frame, ask.node)
		if !exists {
			writeError(writer, http.StatusNotFound, ask.noSuchNode())
			return
		}
		writeJSON(writer, http.StatusOK, srv.tapRows(frame, node, ask))
	}
}

// tapRows builds the one response shape from one node of one epoch.
func (srv *Server) tapRows(frame engine.Tap, node engine.NodeTap, ask rowsAsk) inspect.Rows {
	provenance := inspect.Provenance{Run: srv.runOfEpoch(frame.Pipeline, frame.Epoch), Epoch: frame.Epoch,
		ComputedAt: frame.Time}
	source := ask.liveness(srv.running(frame.Pipeline))
	sampled := node.Sample
	if ask.side == inspect.SideIn {
		if len(node.Inputs) == 0 {
			rows := inspect.Rows{Source: source, Provenance: provenance, Schema: []inspect.Column{},
				Rows: [][]json.RawMessage{}, Weights: []int64{}, Note: "this node reads no other node: it is a source"}
			ask.describe(&rows, node)
			return rows
		}
		input, exists := frameNode(frame, node.Inputs[0])
		if !exists {
			rows := inspect.Rows{Source: source, Provenance: provenance, Note: "the rows going in were not sampled"}
			ask.describe(&rows, node)
			return rows
		}
		sampled = input.Sample
	}
	if sampled == nil {
		rows := inspect.Rows{Source: source, Provenance: provenance, Schema: []inspect.Column{},
			Rows: [][]json.RawMessage{}, Weights: []int64{},
			Note: "this node's rows were not sampled: ask the live stream to watch it"}
		ask.describe(&rows, node)
		return rows
	}
	rows := inspect.RowsFromSample(cut(*sampled, ask.limit), source, provenance)
	rows.Side = ask.side
	if ask.side == inspect.SideOut || ask.side == inspect.SideDropped {
		rows.Dropped = inspect.DroppedRows(node.DroppedRows, droppedBy(node))
	}
	if ask.side == inspect.SideDropped {
		// A dropped row is an input row, and it is read under the step's
		// own columns: the steps that drop rows are a filter and a
		// table's expectations, and neither changes the columns.
		rows.Rows, rows.Weights, rows.Positions, rows.Origins = [][]json.RawMessage{}, []int64{}, nil, nil
		rows.Provenance.Sampled, rows.Provenance.Total = len(rows.Dropped), node.DroppedIn
		rows.Provenance.Truncated = len(rows.Dropped) < node.DroppedIn
	}
	ask.describe(&rows, node)
	return rows
}

// droppedBy names what dropped a row when no rule says: the step itself.
func droppedBy(node engine.NodeTap) string {
	if node.Label != "" {
		return node.Label
	}
	return node.Kind
}

// cut returns at most limit of a sample's rows, keeping the totals, so a
// caller asking for fewer rows than were sampled gets fewer rows and an
// honest count of what the node produced.
func cut(sample inspect.Sample, limit int) inspect.Sample {
	if limit <= 0 || len(sample.Rows) <= limit {
		return sample
	}
	picked := inspect.Pick(len(sample.Rows), limit)
	rows := make([]inspect.Row, 0, len(picked))
	for _, position := range picked {
		rows = append(rows, sample.Rows[position])
	}
	sample.Rows, sample.Shown = rows, len(rows)
	return sample
}

// previewRows fills the one response shape from a preview step.
func previewRows(report *inspect.Report, step *inspect.Step, ask rowsAsk) inspect.Rows {
	provenance := previewProvenance(report)
	sample := step.Sample
	if ask.side == inspect.SideIn && len(step.Inputs) > 0 {
		if input := report.Step(step.Inputs[0]); input != nil {
			step, sample = input, input.Sample
		}
	}
	rows := inspect.Rows{Source: inspect.FromPreview, Provenance: provenance, Schema: []inspect.Column{},
		Rows: [][]json.RawMessage{}, Weights: []int64{}}
	if sample != nil {
		rows = inspect.RowsFromSample(*sample, inspect.FromPreview, provenance)
	}
	rows.Side = ask.side
	rows.Dropped = inspect.DroppedRows(step.DroppedRows, step.Label)
	if ask.side == inspect.SideDropped {
		// A dropped row is an input row, and it is read under the step's
		// own columns: the steps that drop rows are a filter and a
		// table's expectations, and neither changes the columns.
		rows.Rows, rows.Weights, rows.Positions, rows.Origins = [][]json.RawMessage{}, []int64{}, nil, nil
		rows.Provenance.Sampled, rows.Provenance.Total = len(rows.Dropped), step.Dropped
		rows.Provenance.Truncated = len(rows.Dropped) < step.Dropped
	}
	rows.Node, rows.Label, rows.Kind = ask.asked, step.Label, step.Kind
	operator := step.Node
	rows.Operator = &operator
	return rows
}

// previewProvenance is what a preview cost: the files and bytes its sources
// read, how long it took, and that it wrote nothing.
func previewProvenance(report *inspect.Report) inspect.Provenance {
	provenance := inspect.Provenance{ComputedAt: time.Now().UTC(), TookMS: report.TookMS}
	for _, source := range report.Sources {
		provenance.FilesRead += source.Files
		provenance.BytesRead += source.Bytes
	}
	return provenance
}

// previewProfileSet is a preview's profiles of one step, in the shape the
// panel draws. The editor's preview answers with it too.
func previewProfileSet(report *inspect.Report, step *inspect.Step, ask rowsAsk) inspect.ProfileSet {
	provenance := previewProvenance(report)
	provenance.Sampled, provenance.Total = step.ProfileRows, step.RowsOut
	provenance.Truncated = step.ProfileRows < step.RowsOut
	operator := step.Node
	profiles := step.Profiles
	if profiles == nil {
		profiles = []inspect.Profile{}
	}
	return inspect.ProfileSet{Node: ask.asked, Operator: &operator, Label: step.Label,
		Source: inspect.FromPreview, Provenance: provenance, Profiles: profiles}
}

// committedRows reads the stored contents of a table node.
func (srv *Server) committedRows(request *http.Request, ask rowsAsk) (inspect.Rows, error) {
	info, exists := srv.svc.Info(ask.pipeline)
	if !exists {
		return inspect.Rows{}, fmt.Errorf("no pipeline %s", strconv.Quote(ask.pipeline))
	}
	name, err := srv.tableOfNode(request, ask)
	if err != nil {
		return inspect.Rows{}, err
	}
	described := info.Table(name)
	if described == nil || described.Location == "" {
		return inspect.Rows{}, fmt.Errorf("table %s is not stored anywhere to read", name)
	}
	ctx, cancel := background(request)
	defer cancel()
	snapshot, err := table.Read(ctx, described.Location, table.Limit(ask.limit))
	if err != nil {
		return inspect.Rows{}, fmt.Errorf("cannot read %s: %w", name, err)
	}
	provenance := inspect.Provenance{Version: snapshot.Version, ComputedAt: time.Now().UTC()}
	rows := inspect.RowsFromSample(inspect.SampleRows(snapshot.Schema, snapshot.Rows, ask.limit, nil), inspect.FromCommitted, provenance)
	rows.Provenance.Total = int(snapshot.Total)
	rows.Provenance.Truncated = int64(rows.Provenance.Sampled) < snapshot.Total
	rows.Node, rows.Table, rows.Kind, rows.Side = ask.asked, name, "table", inspect.SideOut
	return rows, nil
}

// tableOfNode returns the table a node stores, for a committed read.
func (srv *Server) tableOfNode(request *http.Request, ask rowsAsk) (string, error) {
	if frame, found := srv.frame(ask); found {
		if node, exists := frameNode(frame, ask.node); exists && node.Kind == "table" {
			return strings.TrimPrefix(node.Label, "table "), nil
		}
	}
	definition, err := srv.planOf(ask.pipeline)
	if err != nil {
		return "", err
	}
	ctx, cancel := background(request)
	defer cancel()
	nodes, err := inspect.Graph(ctx, definition)
	if err != nil {
		return "", err
	}
	for _, node := range nodes {
		if node.Node == ask.node && node.Kind == "table" {
			return strings.TrimPrefix(node.Label, "table "), nil
		}
	}
	return "", fmt.Errorf("node %s is not a table, so it has no committed rows: ask for the tap or the preview instead", ask.asked)
}

// ---- compare ----

func (srv *Server) handleInspectCompare(writer http.ResponseWriter, request *http.Request) {
	ask, exists := srv.readAsk(writer, request)
	if !exists {
		return
	}
	if ask.source == inspect.FromPreview {
		report, err := srv.preview(request, ask)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
		step := report.Step(ask.node)
		if step == nil {
			writeError(writer, http.StatusNotFound, ask.noSuchNode())
			return
		}
		writeJSON(writer, http.StatusOK, previewComparison(report, step, ask))
		return
	}
	frame, found := srv.frame(ask)
	if !found {
		writeJSON(writer, http.StatusOK, inspect.Comparison{Node: ask.asked, Source: inspect.FromRecorded,
			Align: inspect.AlignNone, Input: ask.nothingYet(), Output: ask.nothingYet(), Columns: []inspect.ColumnDiff{},
			Note: nothingYetNote})
		return
	}
	node, exists := frameNode(frame, ask.node)
	if !exists {
		writeError(writer, http.StatusNotFound, ask.noSuchNode())
		return
	}
	outSide := ask
	outSide.side = inspect.SideOut
	inSide := ask
	inSide.side = inspect.SideIn
	comparison := inspect.Comparison{Node: ask.asked, Label: node.Label, Kind: node.Kind,
		Source: ask.liveness(srv.running(frame.Pipeline)), Align: node.Align, RowsIn: node.RowsIn,
		RowsOut: node.RowsOut, Dropped: node.DroppedIn, Input: srv.tapRows(frame, node, inSide),
		Output: srv.tapRows(frame, node, outSide), Columns: []inspect.ColumnDiff{}}
	operator := node.Node
	comparison.Operator = &operator
	comparison.Provenance = comparison.Output.Provenance
	comparison.Columns = columnDiff(comparison.Input.Schema, comparison.Output.Schema)
	if node.Align == inspect.AlignNone {
		comparison.Note = "this step has no row-for-row correspondence with its input: a join, an aggregate or an AUTO CDC table rebuilds its rows"
	}
	writeJSON(writer, http.StatusOK, comparison)
}

// previewComparison is the side-by-side view of one preview step, which can
// say for each dropped row which condition it failed.
func previewComparison(report *inspect.Report, step *inspect.Step, ask rowsAsk) inspect.Comparison {
	inSide := ask
	inSide.side = inspect.SideIn
	outSide := ask
	outSide.side = inspect.SideOut
	comparison := inspect.Comparison{Node: ask.asked, Label: step.Label, Kind: step.Kind, Source: inspect.FromPreview,
		Provenance: previewProvenance(report), Align: step.Align, RowsIn: step.RowsIn, RowsOut: step.RowsOut,
		Dropped: step.Dropped, Input: previewRows(report, step, inSide), Output: previewRows(report, step, outSide),
		Columns: step.ColumnDiff}
	operator := step.Node
	comparison.Operator = &operator
	// The header counts the rows the panel is showing, which are the ones
	// coming out.
	comparison.Provenance = comparison.Output.Provenance
	if comparison.Columns == nil {
		comparison.Columns = []inspect.ColumnDiff{}
	}
	if step.Pairing != nil {
		comparison.Pairs = step.Pairing.Rows
	}
	return comparison
}

// columnDiff compares two sampled schemas by column name. The schemas of a
// tap are the sampled columns, which is all a watcher has.
func columnDiff(inColumns, outColumns []inspect.Column) []inspect.ColumnDiff {
	diffs := []inspect.ColumnDiff{}
	was := map[string]string{}
	for _, column := range inColumns {
		was[column.Name] = column.Type
	}
	kept := map[string]bool{}
	for position, column := range outColumns {
		diff := inspect.ColumnDiff{Name: column.Name, Change: inspect.ColumnAdded, ToType: column.Type, Position: position}
		if from, found := was[column.Name]; found {
			kept[column.Name] = true
			diff.FromType, diff.Change = from, inspect.ColumnSame
			if from != column.Type {
				diff.Change = inspect.ColumnRetyped
			}
		}
		diffs = append(diffs, diff)
	}
	for _, column := range inColumns {
		if !kept[column.Name] {
			diffs = append(diffs, inspect.ColumnDiff{Name: column.Name, Change: inspect.ColumnRemoved,
				FromType: column.Type, Position: -1})
		}
	}
	return diffs
}

// ---- profile ----

func (srv *Server) handleInspectProfile(writer http.ResponseWriter, request *http.Request) {
	ask, exists := srv.readAsk(writer, request)
	if !exists {
		return
	}
	if ask.source == inspect.FromPreview {
		report, err := srv.preview(request, ask)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, err.Error())
			return
		}
		step := report.Step(ask.node)
		if step == nil {
			writeError(writer, http.StatusNotFound, ask.noSuchNode())
			return
		}
		writeJSON(writer, http.StatusOK, previewProfileSet(report, step, ask))
		return
	}
	frame, found := srv.frame(ask)
	if !found {
		writeJSON(writer, http.StatusOK, inspect.ProfileSet{Node: ask.asked, Source: inspect.FromRecorded,
			Profiles: []inspect.Profile{}, Note: nothingYetNote})
		return
	}
	node, exists := frameNode(frame, ask.node)
	if !exists {
		writeError(writer, http.StatusNotFound, ask.noSuchNode())
		return
	}
	provenance := inspect.Provenance{Run: srv.runOfEpoch(frame.Pipeline, frame.Epoch), Epoch: frame.Epoch,
		ComputedAt: frame.Time, Sampled: node.ProfileRows, Total: node.RowsOut,
		Truncated: node.ProfileRows < node.RowsOut}
	operator := node.Node
	set := inspect.ProfileSet{Node: ask.asked, Operator: &operator, Label: node.Label,
		Source: ask.liveness(srv.running(frame.Pipeline)), Provenance: provenance, Profiles: node.Profiles}
	if set.Profiles == nil {
		set.Profiles = []inspect.Profile{}
		set.Note = "this epoch was not profiled: ask the live stream for profiles"
	}
	writeJSON(writer, http.StatusOK, set)
}

// ---- preview ----

// previewAsk is the body of POST /api/inspect/{p}/preview.
type previewAsk struct {
	// Node is the node the report describes in full. -1, or a node the
	// graph does not have, focuses the last table.
	Node *int `json:"node"`
	// Rows, Bytes, Sample, Focus and TimeoutMS bound what the preview
	// reads and reports. Each one takes its default when it is 0.
	Rows      int   `json:"rows"`
	Bytes     int64 `json:"bytes"`
	Sample    int   `json:"sample"`
	Focus     int   `json:"focus"`
	TimeoutMS int64 `json:"timeout_ms"`
}

func (srv *Server) handleInspectPreview(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, exists := srv.pipelineOr404(writer, name); !exists {
		return
	}
	var ask previewAsk
	if request.Body != nil {
		decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1<<20))
		if err := decoder.Decode(&ask); err != nil && err.Error() != "EOF" {
			writeError(writer, http.StatusBadRequest, "the body must be a JSON object: "+err.Error())
			return
		}
	}
	definition, err := srv.planOf(name)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	focus := -1
	if ask.Node != nil {
		focus = *ask.Node
	}
	budget := inspect.Budget{Rows: ask.Rows, Bytes: ask.Bytes, Sample: ask.Sample, Focus: ask.Focus,
		Timeout: time.Duration(ask.TimeoutMS) * time.Millisecond}
	ctx, cancel := context.WithTimeout(request.Context(), 2*time.Minute)
	defer cancel()
	report, err := inspect.Preview(ctx, definition, inspect.Options{Budget: budget, Focus: focus})
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "cannot preview "+name+": "+err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, report)
}

// preview runs a preview focused on the node that was asked for. It is the
// path behind source=preview on the rows, compare and profile endpoints.
func (srv *Server) preview(request *http.Request, ask rowsAsk) (*inspect.Report, error) {
	definition, err := srv.planOf(ask.pipeline)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(request.Context(), 2*time.Minute)
	defer cancel()
	budget := inspect.Budget{Sample: ask.limit, Focus: ask.limit}
	report, err := inspect.Preview(ctx, definition, inspect.Options{Budget: budget, Focus: ask.node})
	if err != nil {
		return nil, fmt.Errorf("cannot preview %s: %w", ask.pipeline, err)
	}
	return report, nil
}

// planOf returns a pipeline's definition as a plan, for the previews and
// the node list.
func (srv *Server) planOf(name string) (*plan.Pipeline, error) {
	defined, exists := srv.svc.Pipeline(name)
	if !exists {
		return nil, fmt.Errorf("no pipeline %s", strconv.Quote(name))
	}
	planned, exists := defined.(interface {
		Plan() (*plan.Pipeline, error)
	})
	if !exists {
		return nil, fmt.Errorf("pipeline %s is built in Go code, so the inspector cannot compile a preview of it: "+
			"it inspects pipelines defined as a plan (SQL, or the DataFrame API)", name)
	}
	return planned.Plan()
}

// ---- the live stream ----

// handleInspectTap streams one frame per epoch for as long as the client
// reads it, and nothing before or after. It is its own stream, not an event
// on /api/events, for two reasons: a watcher's options (which nodes, how
// many rows, profiles) belong to one client, and the main stream's events
// make the dashboard drop its cached API responses and reload the page's
// data, which an event arriving twice a second must not do. A tap is a
// patch to one panel.
func (srv *Server) handleInspectTap(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, exists := srv.pipelineOr404(writer, name); !exists {
		return
	}
	rows, err := intParam(request, "rows", engine.DefaultTapRows, maxInspectRows)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	nodes, err := nodesParam(request)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	options := engine.WatchOptions{Pipeline: name, Nodes: nodes, Rows: rows,
		Profiles: request.URL.Query().Get("profiles") == "1"}

	controller := http.NewResponseController(writer)
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("X-Accel-Buffering", "no")
	_ = controller.SetWriteDeadline(time.Time{})
	writer.WriteHeader(http.StatusOK)
	if _, err := fmt.Fprint(writer, "retry: 3000\n\n"); err != nil {
		return
	}

	// The watch opens before the replay, so no epoch falls between the two.
	watch := srv.taps.Watch(options)
	defer watch.Close()
	sent := uint64(0)
	for _, frame := range srv.taps.History(name, 0) {
		if !srv.writeTap(writer, frame) {
			return
		}
		sent = frame.Epoch
	}
	if controller.Flush() != nil {
		return
	}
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
		case frame, open := <-watch.Frames:
			if !open {
				return
			}
			if frame.Epoch <= sent && sent > 0 {
				continue // already replayed
			}
			sent = frame.Epoch
			if !srv.writeTap(writer, frame) {
				return
			}
		}
		if controller.Flush() != nil {
			return
		}
	}
}

// tapEvent is one epoch on the wire: the frame, with the update it belongs
// to and whether the pipeline is still running.
type tapEvent struct {
	engine.Tap
	Run    string `json:"run,omitempty"`
	Live   bool   `json:"live"`
	Source string `json:"source"`
}

func (srv *Server) writeTap(writer http.ResponseWriter, frame engine.Tap) bool {
	live := srv.running(frame.Pipeline)
	event := tapEvent{Tap: frame, Run: srv.runOfEpoch(frame.Pipeline, frame.Epoch), Live: live,
		Source: string(inspect.FromRecorded)}
	if live {
		event.Source = string(inspect.FromTap)
	}
	body, err := json.Marshal(event)
	if err != nil {
		return false
	}
	_, err = fmt.Fprintf(writer, "id: %d\nevent: tap\ndata: %s\n\n", frame.Epoch, body)
	return err == nil
}

// ---- asking ----

// nothingYetNote is what the panel says before the first watched epoch.
const nothingYetNote = "no epoch has been sampled yet: rows appear when this pipeline next runs while the panel is open"

// rowsAsk is one question about one node: which pipeline, which node,
// which epoch, which side and how many rows.
type rowsAsk struct {
	pipeline string
	// asked is the node id as the caller wrote it, carried back in the
	// response so a caller holding a document id of its own gets that id
	// back and not one the inspector made up.
	asked    string
	node     int
	epoch    uint64
	anyEpoch bool
	side     inspect.Side
	source   inspect.Source
	limit    int
}

// readAsk parses the parts of a request every inspector endpoint shares. It
// writes the error and returns false when something is wrong.
func (srv *Server) readAsk(writer http.ResponseWriter, request *http.Request) (rowsAsk, bool) {
	ask := rowsAsk{pipeline: request.PathValue("p"), asked: request.PathValue("node"), side: inspect.SideOut, anyEpoch: true}
	if _, exists := srv.pipelineOr404(writer, ask.pipeline); !exists {
		return ask, false
	}
	node, err := strconv.Atoi(ask.asked)
	if err != nil || node < 0 {
		writeError(writer, http.StatusBadRequest, "the node must be an operator id from GET /api/inspect/{pipeline}/nodes")
		return ask, false
	}
	ask.node = node
	query := request.URL.Query()
	switch side := query.Get("side"); side {
	case "", "out":
	case "in":
		ask.side = inspect.SideIn
	case "dropped":
		ask.side = inspect.SideDropped
	default:
		writeError(writer, http.StatusBadRequest, "side must be in, out or dropped")
		return ask, false
	}
	switch source := query.Get("source"); source {
	case "", "tap", "recorded":
		ask.source = inspect.FromRecorded
	case "preview":
		ask.source = inspect.FromPreview
	case "committed":
		ask.source = inspect.FromCommitted
	default:
		writeError(writer, http.StatusBadRequest, "source must be tap, recorded, preview or committed")
		return ask, false
	}
	if value := query.Get("epoch"); value != "" {
		epoch, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			writeError(writer, http.StatusBadRequest, "epoch must be a number")
			return ask, false
		}
		ask.epoch, ask.anyEpoch = epoch, false
	}
	if ask.limit, err = intParam(request, "limit", engine.DefaultTapRows, maxInspectRows); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return ask, false
	}
	return ask, true
}

// liveness says whether the frame a request asked for is the live epoch of
// a running pipeline or a remembered one.
func (ask rowsAsk) liveness(running bool) inspect.Source {
	if running && ask.anyEpoch {
		return inspect.FromTap
	}
	return inspect.FromRecorded
}

func (ask rowsAsk) noSuchNode() string {
	return fmt.Sprintf("pipeline %s has no node %s in this epoch: ask GET /api/inspect/%s/nodes for the node ids",
		ask.pipeline, strconv.Quote(ask.asked), url.PathEscape(ask.pipeline))
}

// nothingYet is the empty response for a pipeline that has not been sampled
// yet, which is the normal state until a watched pipeline runs an epoch.
func (ask rowsAsk) nothingYet() inspect.Rows {
	return inspect.Rows{Node: ask.asked, Side: ask.side, Source: inspect.FromRecorded, Schema: []inspect.Column{},
		Rows: [][]json.RawMessage{}, Weights: []int64{}, Note: nothingYetNote}
}

// describe adds the node's name to a response.
func (ask rowsAsk) describe(rows *inspect.Rows, node engine.NodeTap) {
	rows.Node, rows.Label, rows.Kind, rows.Side = ask.asked, node.Label, node.Kind, ask.side
	operator := node.Node
	rows.Operator = &operator
	if rows.Schema == nil {
		rows.Schema = []inspect.Column{}
	}
	if rows.Rows == nil {
		rows.Rows = [][]json.RawMessage{}
	}
	if rows.Weights == nil {
		rows.Weights = []int64{}
	}
}

// frame returns the epoch a request asks for: the one it names, or the
// newest the pipeline remembers.
func (srv *Server) frame(ask rowsAsk) (engine.Tap, bool) {
	history := srv.taps.History(ask.pipeline, 0)
	if len(history) == 0 {
		return engine.Tap{}, false
	}
	if !ask.anyEpoch {
		for index := len(history) - 1; index >= 0; index-- {
			if history[index].Epoch == ask.epoch {
				return history[index], true
			}
		}
		return engine.Tap{}, false
	}
	// A pipeline on a short trigger runs epochs that change nothing, and
	// the newest epoch is usually one of them. Asked for no epoch in
	// particular, answer with the newest one that moved a row through this
	// node; the response names the epoch, so nothing is hidden.
	for index := len(history) - 1; index >= 0; index-- {
		if node, found := frameNode(history[index], ask.node); found && node.RowsIn+node.RowsOut > 0 {
			return history[index], true
		}
	}
	return history[len(history)-1], true
}

// frameNode returns one node of a frame.
func frameNode(frame engine.Tap, node int) (engine.NodeTap, bool) {
	for _, tapped := range frame.Nodes {
		if tapped.Node == node {
			return tapped, true
		}
	}
	return engine.NodeTap{}, false
}

// running reports whether the pipeline has an update in flight.
func (srv *Server) running(name string) bool {
	current, exists := srv.rec.Current(name)
	return exists && current.State == observe.UpdateRunning
}

// runOfEpoch returns the update an epoch belongs to, empty when no update
// in the history claims it.
func (srv *Server) runOfEpoch(name string, epoch uint64) string {
	if current, exists := srv.rec.Current(name); exists && slices.Contains(current.Epochs, epoch) {
		return strconv.FormatInt(current.ID, 10)
	}
	history := srv.rec.History(name)
	for index := len(history) - 1; index >= 0; index-- {
		if slices.Contains(history[index].Epochs, epoch) {
			return strconv.FormatInt(history[index].ID, 10)
		}
	}
	return ""
}

// nodesParam reads the nodes= query parameter: a comma-separated list of
// operator ids, empty for every node.
func nodesParam(request *http.Request) ([]int, error) {
	value := request.URL.Query().Get("nodes")
	if value == "" {
		return nil, nil
	}
	var nodes []int
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		node, err := strconv.Atoi(part)
		if err != nil || node < 0 {
			return nil, fmt.Errorf("nodes must be a comma-separated list of operator ids, not %s", strconv.Quote(value))
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}
