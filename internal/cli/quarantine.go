package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

func init() {
	Register(&Command{
		Name:    "quarantine",
		Summary: "show committed changes to a table's quarantine, oldest first",
		Usage:   "stream quarantine DIR TABLE [--json] [--limit N]",
		Help: `Give the project folder or stream.yaml and the original table name
(for example, orders). Positive weights count rows held, negative weights
count rows released. The epoch is the pipeline commit for that change.
A full refresh starts a new history. Log or data cleanup can expire history.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			limit := flags.Int("limit", 20, "print at most this many changes (0 for all)")
			asJSON := flags.Bool("json", false, "print JSON")
			var target targetFlag
			target.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 2 {
					return usageError("want a project and a table, got %d arguments", len(args))
				}
				if *limit < 0 {
					return usageError("--limit must not be negative")
				}
				return showQuarantine(ctx, env, args[0], args[1], target, *limit, *asJSON)
			}
		},
	})
}

type quarantineChange struct {
	Version int64           `json:"version"`
	Epoch   uint64          `json:"epoch"`
	Weight  int64           `json:"weight"`
	Row     json.RawMessage `json:"row"`
}

func showQuarantine(ctx context.Context, env *Env, dir, name string, target targetFlag, limit int, asJSON bool) error {
	loaded, err := loadProjectConfig(dir, loadOptions{target: target})
	if err != nil {
		return err
	}
	env = loaded.masked(env)
	owner := loaded.pipelineOf(name)
	if owner == nil {
		return fmt.Errorf("no table named %s in %s", name, loaded.root)
	}
	if loaded.opener != nil {
		ctx = storage.WithOpener(ctx, loaded.opener)
	}
	checkpoint, err := engine.ReadCheckpoint(ctx, loaded.checkpoints, owner.name)
	if err != nil {
		return err
	}
	if checkpoint.RefreshPending {
		return fmt.Errorf("pipeline %s has a pending full refresh; retry after it finishes", owner.name)
	}

	report := struct {
		Pipeline       string             `json:"pipeline"`
		Table          string             `json:"table"`
		CommittedEpoch uint64             `json:"committed_epoch"`
		Truncated      bool               `json:"truncated"`
		Changes        []quarantineChange `json:"changes"`
	}{Pipeline: owner.name, Table: name, CommittedEpoch: checkpoint.Epoch, Changes: []quarantineChange{}}
	location := engine.QuarantineLocation(loaded.tableLocation(name))
	writer := table.WriterID{Pipeline: owner.name, Table: engine.QuarantineName(name)}
history:
	for batch, err := range table.Changes[row.Row](ctx, location, 0, table.AtEpoch(writer, checkpoint.Epoch)) {
		if err != nil {
			return err
		}
		columns := batch.Schema.Columns()
		for _, change := range batch.Delta {
			if limit > 0 && len(report.Changes) == limit {
				report.Truncated = true
				break history
			}
			// Keep each version's column names, including any that match the metadata.
			values := make(map[string]json.RawMessage, len(columns))
			for index, column := range columns {
				values[column.Name] = change.Row.Get(index).AppendJSON(nil)
			}
			encoded, err := json.Marshal(values)
			if err != nil {
				return err
			}
			report.Changes = append(report.Changes, quarantineChange{Version: batch.Commit.Version, Epoch: batch.Commit.Epoch, Weight: change.Weight, Row: encoded})
		}
	}
	if asJSON {
		return writeJSON(env.Stdout, report)
	}
	fmt.Fprintf(env.Stdout, "%s quarantine through epoch %d of %s\n\n", name, checkpoint.Epoch, owner.name)
	if len(report.Changes) == 0 {
		fmt.Fprintln(env.Stdout, "No committed quarantine changes.")
		return nil
	}
	output := grid{header: []string{"version", "epoch", "weight", "row"}, right: []bool{true, true, true}, full: true}
	for _, change := range report.Changes {
		output.add(itoa(change.Version), fmt.Sprint(change.Epoch), fmt.Sprintf("%+d", change.Weight), string(change.Row))
	}
	output.write(env.Stdout, env, "")
	if report.Truncated {
		fmt.Fprintf(env.Stdout, "Showing the first %d changes. Use --limit 0 for all.\n", limit)
	}
	return nil
}
