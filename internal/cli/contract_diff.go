package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/contracts"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/storage"
)

func init() {
	Register(&Command{
		Name:    "contract",
		Summary: "compare what tables promise their readers, or report their quality dimensions",
		Usage:   "stream contract diff OLD [NEW] [--json] | stream contract quality DIR|PIPELINE [--server URL] [--json]",
		Help: `Actions
  diff OLD NEW  compare the tables of two SQL files, two project folders
                or two stream.yaml files. Run it in CI on the file before
                and after a change.
  diff DIR      compare the contracts in the code with the versions the
                catalog recorded when the pipelines last ran.
  quality DIR   sort what each table declares into four quality
                dimensions: completeness, uniqueness, timeliness and
                validity.
  quality PIPELINE --server URL
                the same report from a running stream serve, with the
                status each dimension had at the last update.

diff takes the reader's side. A change is breaking when a reader that
relied on the old promise can break: a column, key or freshness bound is
removed or weakened, a type narrows or changes, a column may now be NULL,
_rescued_data may now hold data, an enforced expectation or gate is removed,
changed or only warns, or a value is removed from an "x IN (...)" rule.
Adding a column, widening a type, making a column NOT NULL and adding a
rule or an allowed value are compatible.

A breaking change is announced when the new contract declares a VERSION
whose major number is above the old one (an old contract with no VERSION
counts as 1.0). stream validate and a deploy from the editor make the same
check against the recorded version, and refuse a breaking change that is
not announced.

Exit status: 0 when nothing breaks, 1 when a breaking change is not
announced or a file does not load, 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			var options contractOptions
			flags.BoolVar(&options.asJSON, "json", false, "print the report as JSON")
			flags.StringVar(&options.storage, "storage", "", "diff DIR: table storage URL, where the catalog is (default DIR/_lake)")
			flags.StringVar(&options.server.address, "server", "", "quality: `URL` of a running stream serve to read the measured status from")
			options.target.register(flags)
			options.server.token = os.Getenv(config.AuthTokenEnv)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) == 0 {
					return usageError("want an action: diff or quality")
				}
				action, rest := args[0], args[1:]
				switch action {
				case "diff":
					if options.server.address != "" {
						return usageError("--server is for quality")
					}
					switch len(rest) {
					case 1:
						if strings.EqualFold(filepath.Ext(rest[0]), ".sql") {
							return usageError("diff with one argument compares a folder with its catalog; to compare a file, give OLD and NEW")
						}
						return contractDiffRecorded(ctx, env, rest[0], options)
					case 2:
						if options.storage != "" {
							return usageError("--storage is for diff DIR, which reads the catalog")
						}
						return contractDiffFiles(ctx, env, rest[0], rest[1], options)
					}
					return usageError("diff wants OLD and NEW, or one folder, got %d arguments", len(rest))
				case "quality":
					if len(rest) != 1 {
						return usageError("quality wants one folder, stream.yaml or pipeline, got %d arguments", len(rest))
					}
					if options.storage != "" {
						return usageError("--storage is for diff")
					}
					return contractQuality(ctx, env, rest[0], options)
				}
				return usageError("unknown action %q: use diff or quality", action)
			}
		},
	})
}

type contractOptions struct {
	asJSON  bool
	storage string
	server  serverOptions
	target  targetFlag // --target: the target of stream.yaml to apply
}

// diffReport is what stream contract diff prints as JSON.
type diffReport struct {
	Old string `json:"old"`
	New string `json:"new"`
	contracts.Report
}

// contractDiffFiles compares the tables two files or folders define.
func contractDiffFiles(ctx context.Context, env *Env, oldPath, newPath string, options contractOptions) error {
	// Loading a folder changes into it, so both paths are made absolute
	// before either is loaded.
	oldAbsolute, err := filepath.Abs(oldPath)
	if err != nil {
		return err
	}
	newAbsolute, err := filepath.Abs(newPath)
	if err != nil {
		return err
	}
	oldPromises, err := promisesOf(oldAbsolute, options.target)
	if err != nil {
		return loadFailure(env, oldPath, err)
	}
	newPromises, err := promisesOf(newAbsolute, options.target)
	if err != nil {
		return loadFailure(env, newPath, err)
	}
	report := diffReport{Old: oldPath, New: newPath, Report: contracts.Diff(oldPromises, newPromises)}
	return finishDiff(env, report, options)
}

// loadFailure reports a side of the diff that does not load: exit 1.
func loadFailure(env *Env, path string, err error) error {
	fmt.Fprintf(env.Stderr, "stream contract diff: %s:\n", path)
	printErrors(env, env.Stderr, splitErrors(err))
	return failed
}

// promisesOf loads a .sql file, a project folder or a stream.yaml and
// returns what each of its tables promises, by table name. Table names are
// unique across the pipelines of a project, so the name alone matches a
// table on both sides, also when one side is a single file.
func promisesOf(path string, target targetFlag) ([]contracts.Promise, error) {
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("no file or folder at %s", path)
	} else if err != nil {
		return nil, err
	}
	var pipelines []*sqlproject.Pipeline
	if !info.IsDir() && strings.EqualFold(filepath.Ext(path), ".sql") {
		vault, err := loadOptions{placeholders: true}.secretsOf("")
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
		root := filepath.Dir(path)
		storage, checkpoints := defaultLake(root)
		loaded, err := sqlproject.Load(sqlproject.Options{Root: root, Storage: storage, Checkpoints: checkpoints, Secrets: vault},
			[]sqlproject.Spec{{Name: name, Files: []string{path}}})
		if err != nil {
			return nil, err
		}
		pipelines = loaded.Pipelines
	} else {
		loaded, err := loadProjectConfig(path, loadOptions{placeholders: true, target: target})
		if err != nil {
			return nil, err
		}
		for _, pipeline := range loaded.pipelines {
			pipelines = append(pipelines, pipeline.p)
		}
	}
	var promises []contracts.Promise
	var errs []error
	for _, pipeline := range pipelines {
		planned, err := pipeline.Plan()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, table := range planned.Tables {
			promises = append(promises, contracts.PromiseOf(table.Name, table))
		}
	}
	return promises, errors.Join(errs...)
}

// contractDiffRecorded compares the contracts of a project's code with the
// versions its catalog recorded.
func contractDiffRecorded(ctx context.Context, env *Env, dir string, options contractOptions) error {
	loaded, err := loadProjectConfig(dir, loadOptions{storage: options.storage, placeholders: true, target: options.target})
	if err != nil {
		return loadFailure(env, dir, err)
	}
	env = loaded.masked(env)
	if loaded.opener != nil {
		ctx = storage.WithOpener(ctx, loaded.opener)
	}
	var recorded, current []contracts.Promise
	var errs []error
	for _, pipeline := range loaded.pipelines {
		planned, err := pipeline.p.Plan()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		store := catalog.Open(loaded.storage)
		names, err := store.ContractTables(ctx, pipeline.name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, table := range planned.Tables {
			current = append(current, contracts.Promise{Table: table.Name, Contract: table.Contract})
			names = slices.DeleteFunc(names, func(name string) bool { return name == table.Name })
			if record, found, err := latestRecord(ctx, store, pipeline.name, table.Name); err != nil {
				errs = append(errs, err)
			} else if found {
				recorded = append(recorded, contracts.Promise{Table: table.Name, Contract: record.Contract})
			}
		}
		// A table the code no longer defines, with a contract on record.
		for _, name := range names {
			if record, found, err := latestRecord(ctx, store, pipeline.name, name); err != nil {
				errs = append(errs, err)
			} else if found {
				recorded = append(recorded, contracts.Promise{Table: name, Contract: record.Contract})
			}
		}
	}
	if len(errs) > 0 {
		return loadFailure(env, dir, errors.Join(errs...))
	}
	report := diffReport{Old: "recorded in " + loaded.storage, New: dir, Report: contracts.Diff(recorded, current)}
	return finishDiff(env, report, options)
}

// latestRecord is the newest contract record of a table: what it promises
// as it runs now. A table whose contract was withdrawn has a record with
// no contract.
func latestRecord(ctx context.Context, store *catalog.Store, pipeline, table string) (catalog.ContractRecord, bool, error) {
	history, found, err := store.ReadContracts(ctx, lineage.TableRef(pipeline, table))
	if err != nil || !found {
		return catalog.ContractRecord{}, false, err
	}
	record, found := history.Latest()
	return record, found, nil
}

// finishDiff prints the report and turns an unannounced break into exit 1.
func finishDiff(env *Env, report diffReport, options contractOptions) error {
	if options.asJSON {
		if err := writeJSON(env.Stdout, report); err != nil {
			return err
		}
	} else {
		printContractDiff(env, env.Stdout, report.Report)
	}
	if report.Failing {
		return failed
	}
	return nil
}

// printContractDiff prints one block per changed table and a summary line.
func printContractDiff(env *Env, writer io.Writer, report contracts.Report) {
	for _, diff := range report.Tables {
		fmt.Fprintf(writer, "%s  %s\n", env.style(ansiBold, diff.Table), tableVerdict(env, diff))
		for _, change := range diff.Changes {
			class, style := "compatible", ansiGreen
			if change.Breaking {
				class, style = "breaking  ", ansiRed
			}
			fmt.Fprintf(writer, "  %s  %s\n", env.style(style, class), change.Detail)
		}
	}
	tables := len(report.Tables)
	fmt.Fprintf(writer, "%s and %s in %s; %s unchanged\n",
		plural(int64(report.Breaking), "breaking change", "breaking changes"),
		plural(int64(report.Compatible), "compatible change", "compatible changes"),
		plural(int64(tables), "table", "tables"), plural(int64(report.Unchanged), "table", "tables"))
	if report.Failing {
		fmt.Fprintln(writer, env.style(ansiRed, "a breaking change is not announced: declare a new major VERSION in the contract, or undo the change"))
	}
}

// tableVerdict is the one-line verdict on a table's changes.
func tableVerdict(env *Env, diff contracts.TableDiff) string {
	versions := ""
	if diff.OldVersion != "" || diff.NewVersion != "" {
		versions = fmt.Sprintf(" (version %s -> %s)", versionOrNone(diff.OldVersion), versionOrNone(diff.NewVersion))
	}
	switch {
	case diff.Failing():
		return env.style(ansiRed, "breaking, not announced"+versions)
	case diff.Breaking:
		return env.style(ansiYellow, "breaking, announced"+versions)
	}
	return env.style(ansiGreen, "compatible"+versions)
}

func versionOrNone(version string) string {
	if version == "" {
		return "none"
	}
	return version
}
