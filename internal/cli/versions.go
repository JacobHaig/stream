package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// The commands over a table's versions: stream tag and stream diff. Both
// work on the table's storage directly, so they need no running server;
// a tag is one object created with PutIfAbsent, safe beside a running
// pipeline.

func init() {
	Register(&Command{
		Name:    "tag",
		Summary: "name a version of a table so that clean-up keeps it, list the names, or delete one",
		Usage:   "stream tag create|list|delete [PIPELINE.]TABLE [NAME] [DIR|stream.yaml] [flags]",
		Help: `A tag is a name for one version of a table. Clean-up (vacuum and log
clean-up) never deletes what a tagged version needs, however old it is, so
the version stays readable until the tag is deleted. Read it in SQL with
FROM table AT (TAG => 'name'), or compare it with stream diff.

Actions
  create  tag a version: the latest one, or --version N. A name is 1 to
          64 letters, digits, '_', '-' and '.'. A tag is never changed: to
          move one, delete it and create it again.
  list    every tag of the table, oldest version first.
  delete  delete a tag. Clean-up may then delete the version.

A full refresh of the table deletes its tags with it. To protect a table
from a full refresh, set pipelines.reset.allowed = false on it.

DIR defaults to the current folder.

Examples
  stream tag create shop.orders before_migration
  stream tag create orders release_12 --version 41 --note "monthly close"
  stream tag list orders
  stream tag delete orders release_12

Exit status: 0 on success, 1 on errors, 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			version := flags.Int64("version", 0, "create: the `version` to tag (default: the latest)")
			note := flags.String("note", "", "create: why the tag is there (one line)")
			creatorFlag := flags.String("by", "", "create: who creates the tag (default: $USER)")
			asJSON := flags.Bool("json", false, "print JSON")
			var target targetFlag
			target.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) < 2 {
					return usageError("want an action (create, list or delete) and a table")
				}
				action, ref, rest := args[0], args[1], args[2:]
				var name string
				switch action {
				case "create", "delete":
					if len(rest) < 1 {
						return usageError("%s needs the tag's name", action)
					}
					name, rest = rest[0], rest[1:]
					if err := table.CheckTagName(name); err != nil {
						return usageError("%v", err)
					}
				case "list":
				default:
					return usageError("unknown action %q: use create, list or delete", action)
				}
				if len(rest) > 1 {
					return usageError("too many arguments")
				}
				if *version != 0 && action != "create" {
					return usageError("--version is for create")
				}
				dir := "."
				if len(rest) == 1 {
					dir = rest[0]
				}
				located, err := locateTable(ctx, dir, ref, target)
				if err != nil {
					return err
				}
				switch action {
				case "create":
					creator := *creatorFlag
					if creator == "" {
						creator = os.Getenv("USER")
					}
					created, err := table.CreateTag(located.ctx, located.location,
						table.Tag{Name: name, Version: *version, CreatedBy: creator, Note: *note})
					if err != nil {
						return err
					}
					if *asJSON {
						return writeJSON(env.Stdout, created)
					}
					fmt.Fprintf(env.Stdout, "tagged version %d of %s as %s\n", created.Version, located.name(), created.Name)
					return nil
				case "delete":
					if err := table.DeleteTag(located.ctx, located.location, name); err != nil {
						return err
					}
					if *asJSON {
						return writeJSON(env.Stdout, map[string]string{"deleted": name})
					}
					fmt.Fprintf(env.Stdout, "deleted tag %s of %s\n", name, located.name())
					return nil
				}
				tags, err := table.Tags(located.ctx, located.location)
				if err != nil {
					return err
				}
				if *asJSON {
					if tags == nil {
						tags = []table.Tag{}
					}
					return writeJSON(env.Stdout, tags)
				}
				if len(tags) == 0 {
					fmt.Fprintf(env.Stdout, "%s has no tags\n", located.name())
					return nil
				}
				output := grid{header: []string{"name", "version", "created", "by", "note"}, right: []bool{false, true}, full: true}
				for _, tag := range tags {
					output.add(tag.Name, itoa(tag.Version), tag.Created.UTC().Format(time.DateTime+" MST"), tag.CreatedBy, tag.Note)
				}
				output.write(env.Stdout, env, "")
				return nil
			}
		},
	})
	Register(&Command{
		Name:    "diff",
		Summary: "compare two versions of a table by key: rows that match, changed, went missing, are new, or share a key",
		Usage:   "stream diff [PIPELINE.]TABLE [DIR|stream.yaml] --from N [--to M] [--key COLUMNS] [flags]",
		Help: `The rows of the two versions are matched by a key: --key, else the KEYS
of the table's contract, else the KEYS of its AUTO CDC flow (with
__START_AT for SCD type 2). With none of those, whole rows are compared.
Every key is in one group:

  match      the same row in both versions
  changed    in both versions, with another value in some column
  missing    only in --from (the row went away)
  extra      only in --to (the row is new)
  duplicate  more than one row has the key in a version; such a key is in
             no other group

The command prints the counts and the first rows of each group (--sample).
It holds both versions in memory. Both must still be readable: tag a
version (stream tag) to keep it from clean-up. --to defaults to the latest
version. DIR defaults to the current folder.

Examples
  stream diff orders --from 12
  stream diff shop.customers --from 3 --to 5 --key id --sample 20
  stream diff orders --from 12 --json --exit-code

Exit status: 0 on success (and with --exit-code, when the versions hold the
same rows), 1 on errors or with --exit-code a difference, 2 for a usage
error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			from := flags.Int64("from", 0, "the older `version` (required)")
			until := flags.Int64("to", 0, "the newer `version` (default: the latest)")
			key := flags.String("key", "", "the key `columns`, separated by commas (default: the table's keys)")
			sample := flags.Int("sample", 10, "show at most `N` rows of each group (at most 100)")
			asJSON := flags.Bool("json", false, "print JSON")
			exitCode := flags.Bool("exit-code", false, "exit 1 when the versions differ")
			var target targetFlag
			target.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) < 1 || len(args) > 2 {
					return usageError("want a table and at most one folder or stream.yaml, got %d arguments", len(args))
				}
				if *from < 1 {
					return usageError("--from needs the older version, from 1")
				}
				dir := "."
				if len(args) == 2 {
					dir = args[1]
				}
				located, err := locateTable(ctx, dir, args[0], target)
				if err != nil {
					return err
				}
				newer := *until
				if newer == 0 {
					if newer, err = table.LatestVersion(located.ctx, located.location); err != nil {
						return err
					}
				}
				options := inspect.DiffOptions{Sample: *sample}
				if *key != "" {
					for _, column := range strings.Split(*key, ",") {
						if column = strings.TrimSpace(column); column != "" {
							options.Key = append(options.Key, column)
						}
					}
					options.KeySource = inspect.KeyGiven
				} else {
					options.Key, options.KeySource = located.key()
				}
				diff, err := inspect.CompareVersions(located.ctx, located.location, *from, newer, options)
				if err != nil {
					return err
				}
				differs := diff.Counts.Changed+diff.Counts.Missing+diff.Counts.Extra+diff.Counts.Duplicate > 0
				if *asJSON {
					if err := writeJSON(env.Stdout, diff); err != nil {
						return err
					}
				} else {
					printDiff(env, located.name(), diff)
				}
				if *exitCode && differs {
					return failed
				}
				return nil
			}
		},
	})
}

// locatedTable is a table of a project, found by name.
type locatedTable struct {
	ctx      context.Context // carries the project's storage opener
	project  *project
	pipeline *sqlPipeline
	table    string
	location string
}

func (located locatedTable) name() string { return located.pipeline.name + "." + located.table }

// key returns the key the table's definition declares, and its source.
func (located locatedTable) key() ([]string, string) {
	definition, err := located.pipeline.p.Plan()
	if err != nil || definition == nil {
		return nil, ""
	}
	for _, defined := range definition.Tables {
		if defined.Name == located.table {
			return inspect.TableKey(defined)
		}
	}
	return nil, ""
}

// locateTable loads the project in dir, with the target of stream.yaml
// that target names, and finds a table named TABLE or PIPELINE.TABLE.
func locateTable(ctx context.Context, dir, ref string, target targetFlag) (locatedTable, error) {
	loaded, err := loadProjectConfig(dir, loadOptions{placeholders: true, target: target})
	if err != nil {
		return locatedTable{}, err
	}
	pipelineName, tableName, qualified := strings.Cut(ref, ".")
	if !qualified {
		tableName = ref
	}
	owner := loaded.pipelineOf(tableName)
	if owner == nil {
		return locatedTable{}, fmt.Errorf("no table named %s in %s", tableName, loaded.root)
	}
	if qualified && owner.name != pipelineName {
		return locatedTable{}, fmt.Errorf("table %s is in pipeline %s, not %s", tableName, owner.name, pipelineName)
	}
	if loaded.opener != nil {
		ctx = storage.WithOpener(ctx, loaded.opener)
	}
	location := loaded.tableLocation(tableName)
	if latest, err := table.LatestVersion(ctx, location); err != nil {
		return locatedTable{}, err
	} else if latest == 0 {
		return locatedTable{}, errors.New("table " + owner.name + "." + tableName + " has no versions yet: run its pipeline first")
	}
	return locatedTable{ctx: ctx, project: loaded, pipeline: owner, table: tableName, location: location}, nil
}

// printDiff prints a keyed diff as text.
func printDiff(env *Env, name string, diff inspect.VersionDiff) {
	fmt.Fprintf(env.Stdout, "%s: version %d to %d, key %s (%s)\n\n", name, diff.FromVersion, diff.ToVersion,
		strings.Join(diff.Key, ", "), diff.KeySource)
	counts := grid{header: []string{"group", "keys", ""}, right: []bool{false, true}, full: true}
	counts.add("rows", fmt.Sprintf("%d to %d", diff.FromRows, diff.ToRows), "rows in each version")
	counts.add("match", fmt.Sprint(diff.Counts.Match), "the same row in both")
	counts.add("changed", fmt.Sprint(diff.Counts.Changed), "another value in some column")
	counts.add("missing", fmt.Sprint(diff.Counts.Missing), fmt.Sprintf("only in version %d", diff.FromVersion))
	counts.add("extra", fmt.Sprint(diff.Counts.Extra), fmt.Sprintf("only in version %d", diff.ToVersion))
	counts.add("duplicate", fmt.Sprint(diff.Counts.Duplicate), fmt.Sprintf("keys held by more than one row (%d in version %d, %d in version %d)",
		diff.Counts.DuplicateFrom, diff.FromVersion, diff.Counts.DuplicateTo, diff.ToVersion))
	counts.write(env.Stdout, env, "")
	keyText := func(values []json.RawMessage) string {
		parts := make([]string, len(values))
		for index, value := range values {
			parts[index] = diff.Key[index] + "=" + string(value)
		}
		return strings.Join(parts, " ")
	}
	rowText := func(values []json.RawMessage) string {
		parts := make([]string, len(values))
		for index, value := range values {
			parts[index] = diff.Columns[index] + "=" + string(value)
		}
		return strings.Join(parts, " ")
	}
	if len(diff.Samples.Changed) > 0 {
		fmt.Fprintf(env.Stdout, "\nchanged (first %d):\n", len(diff.Samples.Changed))
		for _, change := range diff.Samples.Changed {
			var parts []string
			for _, column := range change.Columns {
				for index, name := range diff.Columns {
					if name == column {
						parts = append(parts, fmt.Sprintf("%s %s -> %s", column, change.Before[index], change.After[index]))
					}
				}
			}
			fmt.Fprintf(env.Stdout, "  %s: %s\n", keyText(change.Key), strings.Join(parts, ", "))
		}
	}
	for _, group := range []struct {
		title string
		rows  []inspect.DiffRow
	}{{"missing", diff.Samples.Missing}, {"extra", diff.Samples.Extra}} {
		if len(group.rows) == 0 {
			continue
		}
		fmt.Fprintf(env.Stdout, "\n%s (first %d):\n", group.title, len(group.rows))
		for _, sample := range group.rows {
			fmt.Fprintf(env.Stdout, "  %s\n", rowText(sample.Values))
		}
	}
	if len(diff.Samples.Duplicate) > 0 {
		fmt.Fprintf(env.Stdout, "\nduplicate (first %d):\n", len(diff.Samples.Duplicate))
		for _, duplicate := range diff.Samples.Duplicate {
			fmt.Fprintf(env.Stdout, "  %s: %d rows in version %d, %d in version %d\n", keyText(duplicate.Key),
				duplicate.FromRows, diff.FromVersion, duplicate.ToRows, diff.ToVersion)
		}
	}
}
