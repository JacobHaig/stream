package cli

import (
	"context"
	"flag"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
)

func init() {
	Register(&Command{
		Name:    "config",
		Summary: "print the effective stream.yaml of a project, for a target, or list its targets",
		Usage:   "stream config show|targets [DIR|stream.yaml] [--target NAME]",
		Help: `Actions
  show     print the config as the commands use it: stream.yaml with the
           target merged in and every default filled in. Secrets print as
           "<redacted>". Pipelines found from the folders are listed.
  targets  list the targets of stream.yaml, and mark the one that applies.

Targets
  A target of stream.yaml (targets: {dev: ..., prod: ...}) changes the file
  for one environment: its storage, checkpoints, compute pools, defaults,
  the settings of each pipeline, the server, and saved_settings. Every
  command that loads a project takes --target NAME; without it,
  STREAM_TARGET chooses one; without both, the file applies as written.

Examples
  stream config show
  stream config show --target prod
  STREAM_TARGET=prod stream config show ./shop
  stream config targets

Exit status: 0 on success, 1 on errors, 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			var target targetFlag
			target.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) < 1 || len(args) > 2 {
					return usageError("want show or targets, and at most one folder or stream.yaml, got %d arguments", len(args))
				}
				project := "."
				if len(args) == 2 {
					project = args[1]
				}
				switch args[0] {
				case "show":
					return showConfig(env, project, target)
				case "targets":
					return listTargets(env, project, target)
				}
				return usageError("unknown action %q: want show or targets", args[0])
			}
		},
	})
}

// showConfig prints the effective config of a project for its target.
func showConfig(env *Env, project string, target targetFlag) error {
	cfg, err := config.ForService(project, target.options()...)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	_, err = env.Stdout.Write(cfg.YAML())
	return err
}

// listTargets prints the targets of a project, the one that applies
// first marked with "*".
func listTargets(env *Env, project string, target targetFlag) error {
	cfg, err := config.ForService(project, config.WithTarget(""))
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	if len(cfg.Targets) == 0 {
		fmt.Fprintln(env.Stdout, "stream.yaml has no targets: the file applies as written")
		return nil
	}
	chosen := target.chosen()
	if chosen != "" && !slices.Contains(cfg.Targets, chosen) {
		return fmt.Errorf("unknown target %q (targets: %s)", chosen, strings.Join(cfg.Targets, ", "))
	}
	for _, name := range cfg.Targets {
		mark := " "
		if name == chosen {
			mark = "*"
		}
		fmt.Fprintf(env.Stdout, "%s %s\n", mark, name)
	}
	if chosen == "" {
		fmt.Fprintf(env.Stdout, "no target is chosen: the file applies as written (use --target or %s)\n", config.TargetEnv)
	}
	return nil
}
