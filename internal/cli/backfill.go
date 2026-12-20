package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/observe"
)

// `stream backfill`: run a pipeline of a running server over values of
// one parameter, one update per value (POST .../backfills in
// server/API.md, ADR-0031).

func init() {
	Register(&Command{
		Name:    "backfill",
		Summary: "run a pipeline over a list or range of parameter values, one update per value",
		Usage:   "stream backfill start|list|show|cancel|resume PIPELINE [ID] [flags]",
		Help: `A backfill runs a pipeline of a running 'stream serve' once per value of
one parameter, one value after the other, such as one run per date. Each
value's update reads the input of that value (a folder per day, say) under
a source name of its own and adds its rows to the pipeline's tables as new
data. The pipeline's own sources keep their offsets, and no table is
computed again. A folder read once is not read again, so running a value
twice adds nothing twice.

Actions
  start   start a backfill: --param NAME, and --values A,B,C or --from and
          --to (with --step). --dry-run lists, for each value, the source it
          reads and what each table does, and starts nothing.
  list    the pipeline's backfills, newest first.
  show ID one backfill, with a row per value.
  cancel ID
          stop a running backfill: its running update is canceled, and the
          values after it do not run.
  resume ID
          run the values of an interrupted, failed or canceled backfill
          that did not complete.

A range steps by days for a date parameter (--step 1, 7 or 7d; default
one day), by a duration for a timestamp (--step 1h, needed), and by a
number for an int (default 1). Both ends are included.

A value is refused when it reads no input of its own (every source reads
the same place as the pipeline's), or when its input would change a
table's schema. The rows a backfill adds are not part of a table's
history: a later recompute or full refresh of the table drops them.

--target NAME checks that the server runs that target of stream.yaml, and
stops before anything else when it does not. A backfill always runs with
the server's own target.

Examples
  stream backfill start shop --param day --from 2026-12-01 --to 2026-12-03 --dry-run
  stream backfill start shop --param day --values 2026-12-01,2026-12-05 --reason "late files" --wait
  stream backfill show shop 2
  stream backfill resume shop 2

Exit status: 0 on success, 1 on errors (and for start --wait when the
backfill does not complete), 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			options := &backfillOptions{}
			options.server.register(flags, "`URL` of the running stream serve, such as http://127.0.0.1:8081 (default $"+ServerEnv+", else "+defaultServer+")")
			flags.StringVar(&options.parameter, "param", "", "start: the parameter `NAME` the backfill varies")
			flags.StringVar(&options.values, "values", "", "start: the values, comma-separated")
			flags.StringVar(&options.from, "from", "", "start: the first value of a range")
			flags.StringVar(&options.until, "to", "", "start: the last value of a range (included)")
			flags.StringVar(&options.step, "step", "", "start: the step of a range: days for a date, a duration for a timestamp, a number for an int")
			flags.StringVar(&options.reason, "reason", "", "start: why, for the backfill and its updates (one line)")
			flags.BoolVar(&options.dryRun, "dry-run", false, "start: list what each value would do, and start nothing")
			flags.BoolVar(&options.wait, "wait", false, "start and resume: wait for the backfill to end, and show it")
			flags.BoolVar(&options.asJSON, "json", false, "print JSON")
			options.target.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) < 2 {
					return usageError("want an action and a pipeline")
				}
				action, pipeline := args[0], args[1]
				needsID := slices.Contains([]string{"show", "cancel", "resume"}, action)
				switch {
				case !slices.Contains([]string{"start", "list", "show", "cancel", "resume"}, action):
					return usageError("unknown action %q: want start, list, show, cancel or resume", action)
				case needsID && len(args) != 3:
					return usageError("%s needs the backfill's id: stream backfill %s PIPELINE ID", action, action)
				case !needsID && len(args) != 2:
					return usageError("%s takes a pipeline and nothing else", action)
				case action != "start" && (options.parameter != "" || options.values != "" || options.from != "" || options.until != "" || options.dryRun):
					return usageError("only start takes --param, --values, --from, --to and --dry-run")
				}
				if needsID {
					if _, err := strconv.ParseInt(args[2], 10, 64); err != nil {
						return usageError("backfill id %q: want a number", args[2])
					}
					options.backfillID = args[2]
				}
				client, err := options.server.client(defaultServer)
				if err != nil {
					return usageError("%v", err)
				}
				if options.target.set {
					if err := serverRunsTarget(ctx, client, options.target); err != nil {
						return err
					}
				}
				return backfillCommand(ctx, env, client, action, pipeline, options)
			}
		},
	})
}

type backfillOptions struct {
	server                               serverOptions
	parameter, values, from, until, step string
	reason, backfillID                   string
	dryRun, wait, asJSON                 bool
	target                               targetFlag
}

// serverRunsTarget checks that the server runs the target --target names.
func serverRunsTarget(ctx context.Context, client *apiClient, target targetFlag) error {
	var info struct {
		Target string `json:"target"`
	}
	if err := client.getJSON(ctx, "/api/info", nil, &info); err != nil {
		return err
	}
	return sameTarget(target, info.Target)
}

// backfillAnswer is the answer of POST .../backfills.
type backfillAnswer struct {
	DryRun bool `json:"dry_run"`
	Plan   []struct {
		Value   string `json:"value"`
		Sources []struct {
			Source  string `json:"source"`
			Reads   string `json:"reads"`
			ReadsAs string `json:"as"`
		} `json:"sources"`
		Changes []struct {
			Table    string `json:"table"`
			Decision string `json:"decision"`
			Reason   string `json:"reason"`
		} `json:"changes"`
		Refused string `json:"refused"`
	} `json:"plan"`
	Backfill *observe.Backfill `json:"backfill"`
	Message  string            `json:"message"`
}

func backfillCommand(ctx context.Context, env *Env, client *apiClient, action, pipeline string, options *backfillOptions) error {
	switch action {
	case "list":
		path := pipelinePath(pipeline, "backfills")
		raw, err := client.request(ctx, http.MethodGet, path, nil, nil)
		if err != nil {
			return err
		}
		if options.asJSON {
			return writeIndented(env, raw)
		}
		var list struct {
			Backfills []observe.Backfill `json:"backfills"`
		}
		if err := decodeAnswer(path, raw, &list); err != nil {
			return err
		}
		if len(list.Backfills) == 0 {
			fmt.Fprintf(env.Stdout, "pipeline %s has no backfills\n", pipeline)
			return nil
		}
		table := &grid{header: []string{"ID", "PARAMETER", "STATE", "VALUES", "STARTED", "BY", "REASON"}, full: true}
		for _, backfill := range list.Backfills {
			completed, total := backfill.Counts()
			table.add(strconv.FormatInt(backfill.Number, 10), backfill.Parameter, string(backfill.State),
				fmt.Sprintf("%d of %d", completed, total), backfill.Created.Local().Format("2006-01-02 15:04:05"),
				orDash(backfill.Actor), orDash(backfill.Reason))
		}
		table.write(env.Stdout, env, "")
		return nil
	case "show":
		return showBackfill(ctx, env, client, pipeline, options.backfillID, options.asJSON)
	case "cancel", "resume":
		path := pipelinePath(pipeline, "backfills", options.backfillID, action)
		raw, err := client.request(ctx, http.MethodPost, path, nil, nil)
		if err != nil {
			return err
		}
		if options.asJSON && !options.wait {
			return writeIndented(env, raw)
		}
		if action == "resume" && options.wait {
			return waitBackfill(ctx, env, client, pipeline, options.backfillID, options.asJSON)
		}
		fmt.Fprintf(env.Stdout, "backfill %s of %s: %s\n", options.backfillID, pipeline, map[string]string{"cancel": "canceled", "resume": "resumed"}[action])
		return nil
	}
	return startBackfill(ctx, env, client, pipeline, options)
}

func startBackfill(ctx context.Context, env *Env, client *apiClient, pipeline string, options *backfillOptions) error {
	if options.parameter == "" {
		return usageError("start needs --param NAME")
	}
	if (options.values == "") == (options.from == "" && options.until == "") {
		return usageError("start needs --values, or --from and --to")
	}
	body := map[string]any{"parameter": options.parameter, "dry_run": options.dryRun}
	if options.values != "" {
		var values []string
		for _, value := range strings.Split(options.values, ",") {
			values = append(values, strings.TrimSpace(value))
		}
		body["values"] = values
	} else {
		body["from"], body["to"] = options.from, options.until
		if options.step != "" {
			body["step"] = options.step
		}
	}
	if options.reason != "" {
		body["reason"] = options.reason
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	path := pipelinePath(pipeline, "backfills")
	raw, err := client.request(ctx, http.MethodPost, path, nil, data)
	if err != nil {
		var failure *apiError
		if statusOf(err) == http.StatusConflict && errors.As(err, &failure) && len(failure.Body) > 0 {
			var refused backfillAnswer
			if json.Unmarshal(failure.Body, &refused) == nil && len(refused.Plan) > 0 {
				printBackfillPlan(env, refused)
			}
		}
		return err
	}
	if options.asJSON && !options.wait {
		return writeIndented(env, raw)
	}
	var answer backfillAnswer
	if err := decodeAnswer(path, raw, &answer); err != nil {
		return err
	}
	if answer.DryRun {
		printBackfillPlan(env, answer)
		fmt.Fprintln(env.Stdout, "\ndry run: nothing started")
		return nil
	}
	if answer.Backfill == nil {
		return fmt.Errorf("the server started no backfill: %s", answer.Message)
	}
	backfillID := strconv.FormatInt(answer.Backfill.Number, 10)
	if options.wait {
		return waitBackfill(ctx, env, client, pipeline, backfillID, options.asJSON)
	}
	fmt.Fprintf(env.Stdout, "backfill %s of %s started: %s\nfollow it with: stream backfill show %s %s\n", backfillID, pipeline,
		plural(int64(len(answer.Backfill.Values)), "value", "values"), pipeline, backfillID)
	return nil
}

// printBackfillPlan prints what each value of a backfill would do.
func printBackfillPlan(env *Env, answer backfillAnswer) {
	for _, value := range answer.Plan {
		fmt.Fprintf(env.Stdout, "%s\n", value.Value)
		if value.Refused != "" {
			fmt.Fprintf(env.Stdout, "  refused: %s\n", value.Refused)
		}
		for _, source := range value.Sources {
			fmt.Fprintf(env.Stdout, "  reads %s as %s (source %s)\n", source.Reads, source.ReadsAs, source.Source)
		}
		table := &grid{header: []string{"TABLE", "DECISION", "REASON"}, full: true}
		for _, change := range value.Changes {
			table.add(change.Table, change.Decision, orDash(change.Reason))
		}
		if len(value.Changes) > 0 {
			table.write(env.Stdout, env, "  ")
		}
	}
}

// waitBackfill waits for a backfill to end and shows it.
func waitBackfill(ctx context.Context, env *Env, client *apiClient, pipeline, backfillID string, asJSON bool) error {
	path := pipelinePath(pipeline, "backfills", backfillID)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		var backfill observe.Backfill
		if err := client.getJSON(ctx, path, nil, &backfill); err != nil {
			return err
		}
		if backfill.State.Done() {
			if err := showBackfill(ctx, env, client, pipeline, backfillID, asJSON); err != nil {
				return err
			}
			if backfill.State != observe.BackfillCompleted {
				return &ExitError{Code: 1}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// showBackfill prints one backfill with a row per value.
func showBackfill(ctx context.Context, env *Env, client *apiClient, pipeline, backfillID string, asJSON bool) error {
	path := pipelinePath(pipeline, "backfills", backfillID)
	raw, err := client.request(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return err
	}
	if asJSON {
		return writeIndented(env, raw)
	}
	var backfill observe.Backfill
	if err := decodeAnswer(path, raw, &backfill); err != nil {
		return err
	}
	completed, total := backfill.Counts()
	fmt.Fprintf(env.Stdout, "backfill %d of %s over %s: %s, %d of %d values completed\n", backfill.Number, backfill.Pipeline,
		backfill.Parameter, backfill.State, completed, total)
	if backfill.Reason != "" {
		fmt.Fprintf(env.Stdout, "reason: %s\n", backfill.Reason)
	}
	if backfill.Error != "" {
		fmt.Fprintf(env.Stdout, "error: %s\n", backfill.Error)
	}
	fmt.Fprintln(env.Stdout)
	table := &grid{header: []string{"VALUE", "STATE", "UPDATE", "ROWS READ", "ROWS", "DURATION", "ERROR"}, right: []bool{false, false, true, true, true, true}, full: true}
	for _, value := range backfill.Values {
		update := "-"
		if value.UpdateID > 0 {
			update = strconv.FormatInt(value.UpdateID, 10)
		}
		duration := "-"
		if value.DurationMS > 0 {
			duration = (time.Duration(value.DurationMS) * time.Millisecond).String()
		}
		table.add(value.Value, string(value.State), update, strconv.FormatInt(value.RowsRead, 10), strconv.FormatInt(value.Rows, 10),
			duration, orDash(value.Error))
	}
	table.write(env.Stdout, env, "")
	return nil
}
