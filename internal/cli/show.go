package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

func init() {
	Register(&Command{
		Name:    "show",
		Summary: "print a table's rows, schema, or schema and version history",
		Usage:   "stream show TABLE [--dir DIR | --storage URL] [--limit 20] [--version N | --tag NAME | --at TIME] [--schema] [--history] [--json]",
		Help: `TABLE is a table name, looked up under the storage, or a table location
(a path or URL). The table is resolved as 'stream run' resolves it: the
storage is --storage, else the storage of the project's stream.yaml, else
DIR/_lake. The project folder is --dir, else the working folder, and --dir
may name the stream.yaml itself. The config's s3 settings are used to read
the table, so a lake on S3 needs no extra flags.

--version, --tag and --at print the rows of an older version: the version
of that number, the version a tag names (stream tag), or the latest version
committed at or before a time ('2026-12-01 10:00:00', UTC unless it names a
zone). The version must still be readable: clean-up deletes untagged
versions after the retention period.`,
		Flags: func(fs *flag.FlagSet) func(context.Context, *Env, []string) error {
			o := &showOptions{}
			fs.StringVar(&o.dir, "dir", "", "the pipeline folder or its stream.yaml (default: the working folder)")
			fs.StringVar(&o.storage, "storage", "", "table storage `URL`, overriding the project's (default ./_lake)")
			fs.IntVar(&o.limit, "limit", 20, "print at most `n` rows (0: all)")
			o.target.register(fs)
			fs.BoolVar(&o.schema, "schema", false, "print the schema instead of the rows")
			fs.BoolVar(&o.history, "history", false, "print the schema versions and the table versions")
			fs.BoolVar(&o.json, "json", false, "print JSON")
			fs.Int64Var(&o.version, "version", 0, "print the rows of this `version`")
			fs.StringVar(&o.tag, "tag", "", "print the rows of the version this tag `name` names")
			fs.StringVar(&o.moment, "at", "", "print the rows of the latest version committed at or before this `time`")
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 1 {
					return usageError("want one table, got %d arguments", len(args))
				}
				older := 0
				for _, given := range []bool{o.version != 0, o.tag != "", o.moment != ""} {
					if given {
						older++
					}
				}
				if older > 1 {
					return usageError("give one of --version, --tag and --at")
				}
				if older > 0 && (o.schema || o.history) {
					return usageError("--version, --tag and --at print rows; they cannot be combined with --schema or --history")
				}
				if o.limit < 0 {
					return usageError("--limit must not be negative")
				}
				return show(ctx, env, args[0], o)
			}
		},
	})
}

type showOptions struct {
	dir, storage          string
	target                targetFlag
	limit                 int
	schema, history, json bool
	// version, tag and at name an older version to print; at most one
	// is set.
	version     int64
	tag, moment string
}

// readOptions returns the read options of an older version, when one is
// asked for.
func (options *showOptions) readOptions(ctx context.Context, loc string) ([]table.ReadOption, error) {
	version := options.version
	switch {
	case options.tag != "":
		tag, err := table.ReadTag(ctx, loc, options.tag)
		if err != nil {
			return nil, err
		}
		version = tag.Version
	case options.moment != "":
		parsed, err := row.ParseTimestamp(options.moment)
		if err != nil {
			return nil, usageError("--at: %v", err)
		}
		if version, err = table.VersionAt(ctx, loc, parsed.Time()); err != nil {
			return nil, err
		}
	}
	if version == 0 {
		return nil, nil
	}
	return []table.ReadOption{table.AtVersion(version)}, nil
}

// resolve returns the location of the TABLE argument and the opener that
// reads it, resolving the table the way `stream run` does.
//
// An argument that is a path or a URL is used as given. A bare name is
// looked up under the storage: --storage when set, else the storage of the
// project's config file (stream.yaml), else DIR/_lake. The config's s3
// settings open the location either way, so that show reaches the lake a
// configured run wrote to. The project is --dir, else the working folder;
// --dir may name the config file itself, as the argument of `stream run`
// may.
func (o *showOptions) resolve(name string) (string, storage.Opener, error) {
	dir := o.dir
	if dir == "" {
		dir = "."
	}
	file, err := configFile(dir)
	if err != nil {
		return "", nil, err
	}
	var cfg *config.Config
	var opener storage.Opener
	if file == "" {
		if err := o.target.noConfigTarget(dir); err != nil {
			return "", nil, err
		}
	} else {
		if cfg, err = config.Load(file, o.target.options()...); err != nil {
			return "", nil, err
		}
		opener = server.S3Opener(cfg)
	}
	if strings.Contains(name, "://") || strings.ContainsRune(name, filepath.Separator) || strings.Contains(name, "/") {
		loc, err := absURL(name)
		return loc, opener, err
	}
	base := o.storage
	switch {
	case base != "":
	case cfg != nil:
		base = cfg.Storage // already absolute, and relative to the config's folder
	case o.dir != "":
		base = filepath.Join(o.dir, lakeDir)
	default:
		base = lakeDir
	}
	if base, err = absURL(base); err != nil {
		return "", nil, err
	}
	return joinURL(base, name), opener, nil
}

func show(ctx context.Context, env *Env, name string, o *showOptions) error {
	loc, opener, err := o.resolve(name)
	if err != nil {
		return err
	}
	if opener != nil {
		ctx = storage.WithOpener(ctx, opener)
	}
	version, err := table.LatestVersion(ctx, loc)
	if err != nil {
		return err
	}
	if version == 0 {
		msg := fmt.Sprintf("no table at %s (it has no commits yet, or the name is wrong)", loc)
		if names := tablesNear(loc); len(names) > 0 {
			msg += "; tables there: " + strings.Join(names, ", ")
		}
		return &ExitError{Code: 1, Err: fmt.Errorf("%s", msg)}
	}
	switch {
	case o.history:
		return showHistory(ctx, env, name, loc, o.json)
	case o.schema:
		return showSchema(ctx, env, name, loc, version, o.json)
	}
	return showRows(ctx, env, name, loc, o)
}

// tablesNear lists the tables in the local folder that holds loc.
func tablesNear(loc string) []string {
	if strings.Contains(loc, "://") {
		return nil
	}
	entries, err := os.ReadDir(filepath.Dir(loc))
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), "_") || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(loc), e.Name(), "_log")); err == nil {
			out = append(out, e.Name())
		}
	}
	return out
}

func showRows(ctx context.Context, env *Env, name, loc string, o *showOptions) error {
	options, err := o.readOptions(ctx, loc)
	if err != nil {
		return err
	}
	snapshot, err := table.Read(ctx, loc, options...)
	if err != nil {
		return err
	}
	total, version := snapshot.Total, snapshot.Version
	limit := int64(o.limit)
	if limit == 0 {
		limit = total
	}
	// Each row is printed as many times as its weight.
	each := func(fn func(r row.Row)) {
		n := int64(0)
		for _, c := range snapshot.Rows {
			for range c.Weight {
				if n >= limit {
					return
				}
				fn(c.Row)
				n++
			}
		}
	}
	cols := snapshot.Schema.Columns()
	if o.json {
		out := struct {
			Table    string            `json:"table"`
			Location string            `json:"location"`
			Version  int64             `json:"version"`
			Schema   []columnReport    `json:"schema"`
			Total    int64             `json:"total_rows"`
			Rows     []json.RawMessage `json:"rows"`
		}{Table: name, Location: loc, Version: version, Schema: columnsOf(snapshot.Schema), Total: total, Rows: []json.RawMessage{}}
		each(func(r row.Row) {
			var b []byte
			b = append(b, '{')
			for i, c := range cols {
				if i > 0 {
					b = append(b, ',')
				}
				k, _ := json.Marshal(c.Name)
				b = append(b, k...)
				b = append(b, ':')
				b = r.Get(i).AppendJSON(b)
			}
			out.Rows = append(out.Rows, append(b, '}'))
		})
		return writeJSON(env.Stdout, out)
	}
	g := &grid{header: make([]string, len(cols)), right: make([]bool, len(cols))}
	for i, c := range cols {
		g.header[i] = c.Name
		g.right[i] = c.Kind == row.KindInt || c.Kind == row.KindFloat
	}
	each(func(r row.Row) {
		cells := make([]string, len(cols))
		for i := range cols {
			v := r.Get(i)
			if v.IsNull() {
				cells[i] = "NULL"
			} else {
				cells[i] = v.String()
			}
		}
		g.add(cells...)
	})
	fmt.Fprintf(env.Stdout, "%s  %s\n\n", env.style(ansiBold, name), env.style(ansiDim, fmt.Sprintf("version %d  %s", version, loc)))
	if len(cols) == 0 {
		fmt.Fprintln(env.Stdout, "(no columns)")
		return nil
	}
	g.write(env.Stdout, env, "")
	shown := min(total, limit)
	fmt.Fprintf(env.Stdout, "\n%s", plural(total, "row", "rows"))
	if shown < total {
		fmt.Fprintf(env.Stdout, " (showing %d; --limit 0 for all)", shown)
	}
	fmt.Fprintln(env.Stdout)
	return nil
}

func columnsOf(s *row.Schema) []columnReport {
	out := []columnReport{}
	for _, c := range s.Columns() {
		out = append(out, columnReport{Name: c.Name, Type: c.TypeName()})
	}
	return out
}

func showSchema(ctx context.Context, env *Env, name, loc string, version int64, asJSON bool) error {
	hist, err := table.SchemaHistory(ctx, loc)
	if err != nil {
		return err
	}
	var cur *row.Schema
	var sv int64
	if n := len(hist); n > 0 {
		cur, sv = hist[n-1].Schema, hist[n-1].SchemaVersion
	}
	if asJSON {
		return writeJSON(env.Stdout, struct {
			Table         string         `json:"table"`
			Location      string         `json:"location"`
			Version       int64          `json:"version"`
			SchemaVersion int64          `json:"schema_version"`
			Schema        []columnReport `json:"schema"`
		}{name, loc, version, sv, columnsOf(cur)})
	}
	fmt.Fprintf(env.Stdout, "%s  %s\n\n", env.style(ansiBold, name), env.style(ansiDim, fmt.Sprintf("schema version %d, table version %d", sv, version)))
	g := &grid{header: []string{"#", "column", "type"}, right: []bool{true}}
	for i, c := range cur.Columns() {
		g.add(fmt.Sprint(i+1), c.Name, c.TypeName())
	}
	g.write(env.Stdout, env, "")
	return nil
}

func showHistory(ctx context.Context, env *Env, name, loc string, asJSON bool) error {
	hist, err := table.SchemaHistory(ctx, loc)
	if err != nil {
		return err
	}
	commits, err := table.Log(ctx, loc)
	if err != nil {
		return err
	}
	type schemaVersion struct {
		SchemaVersion int64          `json:"schema_version"`
		Version       int64          `json:"version"`
		Time          time.Time      `json:"time"`
		Changes       []string       `json:"changes"`
		Schema        []columnReport `json:"schema"`
	}
	type tableVersion struct {
		Version       int64     `json:"version"`
		Time          time.Time `json:"time"`
		Operation     string    `json:"operation"`
		Writer        string    `json:"writer,omitempty"`
		Epoch         uint64    `json:"epoch,omitempty"`
		Files         int       `json:"files"`
		Changes       int64     `json:"changes"`
		SchemaVersion int64     `json:"schema_version"`
	}
	var svs []schemaVersion
	for _, h := range hist {
		sv := schemaVersion{SchemaVersion: h.SchemaVersion, Version: h.Version, Time: h.Timestamp, Schema: columnsOf(h.Schema), Changes: []string{}}
		for _, c := range h.Changes {
			sv.Changes = append(sv.Changes, humanize(c.String()))
		}
		svs = append(svs, sv)
	}
	var tvs []tableVersion
	for _, c := range commits {
		tv := tableVersion{Version: c.Version, Time: c.Timestamp, Epoch: c.Epoch, Files: len(c.Adds), SchemaVersion: c.SchemaVersion}
		for _, a := range c.Adds {
			tv.Changes += a.Rows
		}
		if c.Writer != nil {
			tv.Writer = c.Writer.String()
		}
		switch {
		case c.Operation != "":
			tv.Operation = c.Operation
		case c.Checkpoint && c.Writer == nil:
			tv.Operation = "compact"
		case !c.DataChange:
			tv.Operation = "no change"
		default:
			tv.Operation = "write"
		}
		tvs = append(tvs, tv)
	}
	if asJSON {
		return writeJSON(env.Stdout, struct {
			Table    string          `json:"table"`
			Location string          `json:"location"`
			Schemas  []schemaVersion `json:"schemas"`
			Versions []tableVersion  `json:"versions"`
		}{name, loc, svs, tvs})
	}
	w := env.Stdout
	fmt.Fprintf(w, "%s  %s\n\n%s\n", env.style(ansiBold, name), env.style(ansiDim, loc), env.style(ansiBold, "schema versions"))
	g := &grid{header: []string{"schema", "since version", "time", "changes"}, right: []bool{true, true}}
	for _, sv := range svs {
		changes := strings.Join(sv.Changes, ", ")
		if sv.SchemaVersion == 1 {
			var cs []string
			for _, c := range sv.Schema {
				cs = append(cs, c.Name+" "+c.Type)
			}
			changes = "created: " + strings.Join(cs, ", ")
		}
		g.add(fmt.Sprint(sv.SchemaVersion), fmt.Sprint(sv.Version), sv.Time.Local().Format(time.DateTime), changes)
	}
	g.write(w, env, "  ")
	fmt.Fprintf(w, "\n%s\n", env.style(ansiBold, "table versions"))
	g = &grid{header: []string{"version", "time", "operation", "epoch", "changes", "schema"}, right: []bool{true, false, false, true, true, true}}
	for _, tv := range tvs {
		epoch := ""
		if tv.Epoch > 0 {
			epoch = fmt.Sprint(tv.Epoch)
		}
		g.add(fmt.Sprint(tv.Version), tv.Time.Local().Format(time.DateTime), tv.Operation, epoch, fmt.Sprint(tv.Changes), fmt.Sprint(tv.SchemaVersion))
	}
	g.write(w, env, "  ")
	return nil
}
