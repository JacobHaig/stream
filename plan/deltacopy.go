package plan

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/table"
)

// The Delta copy of a table, as table properties (SQL TBLPROPERTIES). See
// ADR-0042.
//
//	delta.copy = 'true'                       a copy beside the table, at <table location>_delta
//	delta.copy = 's3://lake/delta/orders'     a copy at that location (a URL or an absolute path)
//	delta.copy = 'false'                      no copy (the default)
//	delta.copy.weights = 'rows'               a row of weight n is n rows (the default)
//	delta.copy.weights = 'column'             one row, with its weight in _weight
//	delta.copy.checkpointInterval = '10'      a Delta checkpoint every 10 versions (the default)
//	delta.copy.deletedFileRetentionDuration = 'interval 7 days'
//	                                          how long a removed data file stays (the default)
//	delta.copy.logRetentionDuration = 'interval 30 days'
//	                                          how long a log entry stays (the default)
//
// With a copy, every commit of the table is followed by a commit of the
// copy in the same epoch, so Spark, DuckDB, delta-rs and other Delta
// readers read the table's rows. Removing the property stops the copy and
// leaves it as it is.
const (
	DeltaCopyProperty        = "delta.copy"
	DeltaCopyWeightsProperty = "delta.copy.weights"
)

// DeltaCopy is the Delta copy a table's properties ask for.
type DeltaCopy struct {
	// Location is where the copy is written; "" when the table has none.
	Location string
	Weights  deltacopy.Weights
	// Maintenance sets the copy's checkpoints and clean-up.
	Maintenance deltacopy.Maintenance
}

// On reports whether the table has a copy.
func (copySettings DeltaCopy) On() bool { return copySettings.Location != "" }

// DeltaCopyOf returns the Delta copy that properties ask for, for a table
// at tableLocation. A value it cannot read is an error.
func DeltaCopyOf(properties map[string]string, tableLocation string) (DeltaCopy, error) {
	var out DeltaCopy
	maintenance, err := deltacopy.MaintenanceOf(properties)
	if err != nil {
		return DeltaCopy{}, err
	}
	out.Maintenance = maintenance
	if text, ok := properties[DeltaCopyWeightsProperty]; ok {
		switch lower(strings.TrimSpace(text)) {
		case "rows":
			out.Weights = deltacopy.Rows
		case "column":
			out.Weights = deltacopy.Column
		default:
			return DeltaCopy{}, fmt.Errorf("%s = %q: want 'rows' (a row of weight n is n rows) or 'column' (the weight in %s)",
				DeltaCopyWeightsProperty, text, deltacopy.WeightColumn)
		}
	}
	text, ok := properties[DeltaCopyProperty]
	if !ok {
		return out, nil
	}
	value := strings.TrimSpace(text)
	switch lower(value) {
	case "false":
		return out, nil
	case "true":
		if tableLocation == "" {
			return DeltaCopy{}, fmt.Errorf("%s = true: the table has no location to put the copy beside; give a location", DeltaCopyProperty)
		}
		out.Location = deltacopy.Beside(tableLocation)
		return out, nil
	}
	if !strings.Contains(value, "://") && !filepath.IsAbs(value) {
		return DeltaCopy{}, fmt.Errorf("%s = %q: want true, false, a URL such as 's3://lake/delta/orders', or an absolute path", DeltaCopyProperty, text)
	}
	if strings.TrimRight(value, "/") == strings.TrimRight(tableLocation, "/") {
		return DeltaCopy{}, fmt.Errorf("%s = %q: that is the table's own location; the copy needs a location of its own", DeltaCopyProperty, text)
	}
	out.Location = value
	return out, nil
}

// TableSinks returns the extra sinks of a table of a pipeline: the sinks
// of its definition, then its Delta copy when its properties ask for one.
func TableSinks(pipeline *Pipeline, definition *Table) ([]Sink, error) {
	location := cmp(definition.Location, TableLocation(pipeline.Storage, definition.Name))
	copySettings, err := DeltaCopyOf(definition.Properties, location)
	if err != nil {
		return nil, err
	}
	if !copySettings.On() {
		return definition.Sinks, nil
	}
	sinks := append([]Sink(nil), definition.Sinks...)
	return append(sinks, deltacopy.New(deltacopy.Config{
		Table:       location,
		Writer:      table.WriterID{Pipeline: pipeline.Name, Table: definition.Name},
		Location:    copySettings.Location,
		Weights:     copySettings.Weights,
		Maintenance: copySettings.Maintenance,
	})), nil
}
