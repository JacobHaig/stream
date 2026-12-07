package pageviews

import (
	"io/fs"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream"
)

// sqlFiles are the .sql files of the SQL version.
var sqlFiles = []string{"bronze.sql", "silver.sql", "users.sql", "gold.sql"}

// SQLPipeline defines the pipeline from the .sql files in files (the folder
// examples/medallion-sql). skipHealthChecks is the day 3 edit: it uses
// _edits/silver.sql instead of silver.sql.
//
// The .sql files name the landing folders with relative paths, such as
// 'landing/page_views/', as the stream command line tool expects. So
// layout.Root must be a local folder, and the working folder must be
// layout.Root while the pipeline runs.
func SQLPipeline(layout Layout, files fs.FS, skipHealthChecks bool) (*stream.Pipeline, error) {
	// 1. Copy the .sql files into the project folder, as they are on this
	//    day. On day 3 this replaces silver.sql with the edited one, just
	//    as if you had edited the file.
	if err := writeSQLFiles(layout.Root, files, skipHealthChecks); err != nil {
		return nil, err
	}

	// 2. Load every .sql file of the folder as one pipeline named
	//    "medallion". Its tables are stored in the lake.
	p := stream.NewPipeline("medallion", stream.Storage(layout.Lake()))
	if err := p.LoadSQLDir(layout.Root); err != nil {
		return nil, err
	}
	return p, nil
}

// writeSQLFiles copies the .sql files from files into the folder dir.
func writeSQLFiles(dir string, files fs.FS, skipHealthChecks bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range sqlFiles {
		from := name
		if name == "silver.sql" && skipHealthChecks {
			from = "_edits/silver.sql"
		}
		text, err := fs.ReadFile(files, from)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name), text, 0o644); err != nil {
			return err
		}
	}
	return nil
}
