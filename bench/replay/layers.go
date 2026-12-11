package replay

import (
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// A Layer is one part of the medallion pipeline, so that the cost of an
// update can be read as "this much went into bronze ingest, this much
// into AUTO CDC, this much into the gold views" rather than as a list of
// operators.
type Layer int

// The layers, in the order they are reported.
const (
	LSource  Layer = iota // the two file sources
	LBronze               // events_raw: every delivered record
	LEvents               // AUTO CDC SCD1 into events, with its expectation
	LUsers                // AUTO CDC SCD1 into users
	LHistory              // AUTO CDC SCD2 into users_history
	LGold                 // the three materialized views and the join
	LOther                // anything the map above does not name
	NumLayers
)

// LayerNames names each layer for the report.
var LayerNames = [...]string{"source", "bronze", "cdc scd1 events", "cdc scd1 users", "cdc scd2 history", "gold", "other"}

func (layer Layer) String() string { return LayerNames[layer] }

// layerOf says which layer an operator belongs to. The replay pipeline is
// fixed, so this is a fixed reading of the labels the SQL front end gives
// its operators. Operator labels are generic ("group", "join", "scd1"),
// so the ones that do not name their table are placed by which table's
// chain they sit in: the nodes are in topological order, and the front
// end builds one table's chain at a time, so an operator belongs to the
// next "table X" node after it.
//
// TestLayersCoverEveryOperator checks that this placement leaves nothing
// in LOther, so a change to the plan shows up as a failing test instead
// of as a quietly wrong report.
func layerOf(label string, tableAfter string) Layer {
	if strings.HasPrefix(label, "source ") {
		return LSource
	}
	name := strings.TrimPrefix(label, "table ")
	if name == label {
		name = tableAfter // an operator: it belongs to the table it feeds
	}
	switch name {
	case TRaw:
		return LBronze
	case TEvents:
		return LEvents
	case TUsers:
		return LUsers
	case THistory:
		return LHistory
	case THour, TPage, TCountry:
		return LGold
	}
	return LOther
}

// epochLayers returns the layer of each node of an epoch, by the rule in
// layerOf: scan the nodes in order and give each operator the layer of
// the next table node.
func epochLayers(nodes []engine.NodeEvent) []Layer {
	out := make([]Layer, len(nodes))
	next := ""
	for i := len(nodes) - 1; i >= 0; i-- {
		label := nodes[i].Label
		out[i] = layerOf(label, next)
		if name := strings.TrimPrefix(label, "table "); name != label {
			next = name
		}
	}
	return out
}

// addEpoch adds one committed epoch's steps, allocations and per-layer
// operator costs to st.
func (runner *runner) addEpoch(event engine.Event, batchStat *BatchStat) {
	for _, stage := range event.Stages {
		stageIndex := slices.Index(StageNames[:], stage.Name)
		if stageIndex < 0 {
			continue
		}
		batchStat.Stages[stageIndex] += time.Duration(stage.DurationUS) * time.Microsecond
		batchStat.StageBytes[stageIndex] += stage.AllocBytes
		batchStat.StageObjects[stageIndex] += stage.AllocObjects
	}
	layers := epochLayers(event.Nodes)
	for i, node := range event.Nodes {
		layer := layers[i]
		batchStat.LayerBytes[layer] += node.AllocBytes
		batchStat.LayerObjects[layer] += node.AllocObjects
		batchStat.LayerRowsIn[layer] += int64(node.RowsIn)
	}
}
