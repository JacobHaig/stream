package pageviews

import (
	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/examples/internal/tables"
)

// Layout says where the example keeps its data. Everything is under one
// folder (or s3:// URL), Root:
//
//	Root/landing/page_views/  the page view files (JSON)
//	Root/landing/users/       the user change files (CSV)
//	Root/_lake/<table>        the tables
//	Root/_lake/_checkpoints/  what the engine has done so far
//
// This is also the layout the stream command line tool uses for a folder of
// .sql files, so "stream run Root" works on the SQL version's folder.
type Layout struct {
	Root string
}

// Landing is the folder where new input files arrive.
func (l Layout) Landing() string { return tables.Under(l.Root, "landing") }

// PageViewFiles is the folder of the page view files.
func (l Layout) PageViewFiles() string { return tables.Under(l.Landing(), "page_views") }

// UserFiles is the folder of the user change files.
func (l Layout) UserFiles() string { return tables.Under(l.Landing(), "users") }

// Lake is the folder that holds the tables.
func (l Layout) Lake() string { return tables.Under(l.Root, "_lake") }

// Table is the location of one table: where a pipeline with
// stream.Storage(l.Lake()) stores it.
func (l Layout) Table(name string) string { return stream.TableLocation(l.Lake(), name) }

// Checkpoints is the folder where the engine remembers its progress.
func (l Layout) Checkpoints() string { return tables.Under(l.Lake(), "_checkpoints") }
