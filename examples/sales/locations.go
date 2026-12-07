package sales

import "github.com/uhstray-io/stream/stream"

// Locations says where the examples keep their data. Each field is a URL that
// storage.Open accepts: a local folder, or an s3:// URL.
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
		Landing:     under(root, "landing"),
		Lake:        under(root, "lake"),
		Checkpoints: under(root, "checkpoints"),
	}
}

// OrderFiles is the folder of the order files.
func (l Locations) OrderFiles() string { return under(l.Landing, "orders") }

// CustomerFiles is the folder of the customer change files.
func (l Locations) CustomerFiles() string { return under(l.Landing, "customers") }

// PipelineStorage is the folder that holds the tables of one pipeline. It is
// given to stream.Storage.
func (l Locations) PipelineStorage(pipeline string) string { return under(l.Lake, pipeline) }

// Table is the location of one table. stream.TableLocation is the rule that
// stream.Storage uses, so this is exactly where the pipeline stores the
// table. Another pipeline uses it to read the table with table.Source.
func (l Locations) Table(pipeline, table string) string {
	return stream.TableLocation(l.PipelineStorage(pipeline), table)
}

// under returns the folder name inside the folder or URL parent. A query
// ("?region=...") stays at the end, so that it works for s3:// URLs too:
//
//	under("s3://b/demo?region=eu-west-1", "lake") == "s3://b/demo/lake?region=eu-west-1"
//
// It uses the same rule as table locations.
func under(parent, name string) string { return stream.TableLocation(parent, name) }
