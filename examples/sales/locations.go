package sales

import (
	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/examples/internal/tables"
)

// Locations says where the example keeps its data. Each field is a local
// folder or an s3:// URL.
type Locations struct {
	// Landing holds the raw input files, in two folders:
	// Landing/orders/ and Landing/customers/.
	Landing string
	// Lake holds the tables, one folder per pipeline and table:
	// Lake/<pipeline>/<table>.
	Lake string
	// Checkpoints holds the engine's progress, so that a second run only
	// does new work.
	Checkpoints string
}

// LocationsUnder puts all three locations under one root folder or URL.
func LocationsUnder(root string) Locations {
	return Locations{
		Landing:     tables.Under(root, "landing"),
		Lake:        tables.Under(root, "lake"),
		Checkpoints: tables.Under(root, "checkpoints"),
	}
}

// OrderFiles is the folder of the order files.
func (l Locations) OrderFiles() string { return tables.Under(l.Landing, "orders") }

// CustomerFiles is the folder of the customer change files.
func (l Locations) CustomerFiles() string { return tables.Under(l.Landing, "customers") }

// PipelineStorage is the folder that holds the tables of one pipeline.
func (l Locations) PipelineStorage(pipeline string) string {
	return tables.Under(l.Lake, pipeline)
}

// Table is the location of one table. stream.TableLocation is the rule a
// pipeline uses to place its tables under its Storage, so this is exactly
// where the pipeline stores the table. Another pipeline uses it to read the
// table.
func (l Locations) Table(pipeline, table string) string {
	return stream.TableLocation(l.PipelineStorage(pipeline), table)
}
