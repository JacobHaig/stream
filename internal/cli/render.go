package cli

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"slices"
	"strings"
)

func init() {
	Register(&Command{
		Name:    "render",
		Summary: "print each pipeline's SQL with its {{name}} parameters filled in",
		Usage:   "stream render DIR|stream.yaml [--pipeline NAME] [--param NAME=VALUE] [--json]",
		Help: `render prints the SQL that 'stream run' and 'stream serve' execute: every
file of every pipeline, with each {{name}} replaced by its value. A
parameter's value comes from, last one winning: defaults.parameters and the
pipeline's parameters in stream.yaml, the settings 'stream serve' saved,
and --param. A comment before each file names the pipeline, the file and
the values used.

A parameter with no value is an error, as it is for run.

Exit status: 0 on success, 1 when a file cannot be read or a parameter has
no value.`,
		Flags: func(fs *flag.FlagSet) func(context.Context, *Env, []string) error {
			var opts renderOptions
			fs.StringVar(&opts.pipeline, "pipeline", "", "render only the pipeline `NAME`")
			fs.BoolVar(&opts.asJSON, "json", false, "print the result as JSON")
			fs.StringVar(&opts.storage, "storage", "", "table storage `URL` (default DIR/_lake), where saved settings are found")
			fs.StringVar(&opts.checkpoints, "checkpoints", "", "checkpoint `URL` (default <storage>/_checkpoints), where saved settings are found")
			paramFlag(fs, &opts.overrides)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 1 {
					return usageError("want one folder or stream.yaml, got %d arguments", len(args))
				}
				return render(env, args[0], opts)
			}
		},
	})
}

type renderOptions struct {
	loadOptions
	pipeline string
	asJSON   bool
}

// renderedFile is one SQL file with its parameters filled in.
type renderedFile struct {
	Pipeline   string            `json:"pipeline"`
	File       string            `json:"file"`
	Parameters map[string]string `json:"parameters"`
	SQL        string            `json:"sql"`
}

func render(env *Env, arg string, opts renderOptions) error {
	opts.saved = true
	pr, err := loadProjectConfig(arg, opts.loadOptions)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	var files []renderedFile
	found := false
	for _, pipeline := range pr.pipelines {
		if opts.pipeline != "" && pipeline.name != opts.pipeline {
			continue
		}
		found = true
		values := map[string]string{}
		if pipeline.p != nil {
			maps.Copy(values, pipeline.p.Values)
		}
		for i, file := range pipeline.files {
			files = append(files, renderedFile{Pipeline: pipeline.name, File: rel(pr.root, file),
				Parameters: values, SQL: pipeline.src[i]})
		}
	}
	if !found && opts.pipeline != "" {
		return usageError("no pipeline is named %q", opts.pipeline)
	}
	if opts.asJSON {
		if files == nil {
			files = []renderedFile{}
		}
		return writeJSON(env.Stdout, files)
	}
	for i, file := range files {
		if i > 0 {
			fmt.Fprintln(env.Stdout)
		}
		fmt.Fprintln(env.Stdout, env.style(ansiDim, "-- pipeline "+file.Pipeline+": "+file.File+parameterText(file.Parameters)))
		fmt.Fprint(env.Stdout, file.SQL)
		if !strings.HasSuffix(file.SQL, "\n") {
			fmt.Fprintln(env.Stdout)
		}
	}
	return nil
}

// parameterText lists parameter values for the comment before a file.
func parameterText(values map[string]string) string {
	if len(values) == 0 {
		return ""
	}
	pairs := make([]string, 0, len(values))
	for _, name := range slices.Sorted(maps.Keys(values)) {
		pairs = append(pairs, name+"="+values[name])
	}
	return " (" + strings.Join(pairs, ", ") + ")"
}
