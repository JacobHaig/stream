package cli

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/uhstray-io/stream/internal/contracts"
)

// PipelineQuality is the quality dimensions of every table of a pipeline:
// what stream contract quality prints, and the answer of GET
// /api/pipelines/{p}/quality.
type PipelineQuality struct {
	Pipeline string                   `json:"pipeline"`
	Tables   []contracts.TableQuality `json:"tables"`
}

// qualityReport is what stream contract quality prints as JSON.
type qualityReport struct {
	// Measured is true when the report comes from a running server, with
	// the status of the last update; false when it is read from the code.
	Measured  bool              `json:"measured"`
	Pipelines []PipelineQuality `json:"pipelines"`
}

// contractQuality reports the quality dimensions of every table: from the
// code of a project, or from a running server for one pipeline.
func contractQuality(ctx context.Context, env *Env, target string, options contractOptions) error {
	var report qualityReport
	if options.server.address != "" {
		client, err := options.server.client(defaultServer)
		if err != nil {
			return usageError("%v", err)
		}
		var answer PipelineQuality
		if err := client.getJSON(ctx, "/api/pipelines/"+url.PathEscape(target)+"/quality", nil, &answer); err != nil {
			return err
		}
		report = qualityReport{Measured: true, Pipelines: []PipelineQuality{answer}}
	} else {
		loaded, err := loadProjectConfig(target, loadOptions{placeholders: true, target: options.target})
		if err != nil {
			fmt.Fprintf(env.Stderr, "stream contract quality: %s:\n", target)
			printErrors(env, env.Stderr, splitErrors(err))
			return failed
		}
		env = loaded.masked(env)
		var errs []string
		for _, pipeline := range loaded.pipelines {
			planned, err := pipeline.p.Plan()
			if err != nil {
				errs = append(errs, splitErrors(err)...)
				continue
			}
			found := PipelineQuality{Pipeline: pipeline.name, Tables: []contracts.TableQuality{}}
			for _, table := range planned.Tables {
				found.Tables = append(found.Tables, contracts.TableQuality{Table: table.Name,
					Dimensions: contracts.Declared(contracts.PromiseOf(table.Name, table), table.Properties)})
			}
			report.Pipelines = append(report.Pipelines, found)
		}
		if len(errs) > 0 {
			printErrors(env, env.Stderr, errs)
			return failed
		}
	}
	if options.asJSON {
		return writeJSON(env.Stdout, report)
	}
	printQuality(env, report)
	return nil
}

// printQuality prints one block per table: a line per dimension with its
// status and the rules behind it.
func printQuality(env *Env, report qualityReport) {
	writer := env.Stdout
	if !report.Measured {
		fmt.Fprintln(writer, env.style(ansiDim, "declared in the code; use --server to see what the last update measured"))
	}
	for _, pipeline := range report.Pipelines {
		for _, table := range pipeline.Tables {
			fmt.Fprintln(writer, env.style(ansiBold, pipeline.Pipeline+"."+table.Table))
			for _, dimension := range table.Dimensions {
				line := fmt.Sprintf("  %-12s  %s", dimension.Name, statusText(env, dimension.Status))
				if dimension.Detail != "" {
					line += "  " + dimension.Detail
				}
				fmt.Fprintln(writer, strings.TrimRight(line, " "))
				for _, declared := range dimension.Rules {
					fmt.Fprintf(writer, "      %s\n", env.style(ansiDim, ruleText(declared)))
				}
			}
		}
	}
}

// statusText is a dimension status, coloured, in a fixed width.
func statusText(env *Env, status string) string {
	style := ansiDim
	switch status {
	case contracts.StatusOK:
		style = ansiGreen
	case contracts.StatusWarn:
		style = ansiYellow
	case contracts.StatusBreach:
		style = ansiRed
	}
	return env.style(style, fmt.Sprintf("%-10s", status))
}

// ruleText is one rule as a line: where it is declared, its name and text,
// and whether it is enforced.
func ruleText(declared contracts.Rule) string {
	var text strings.Builder
	text.WriteString(declared.Source)
	if declared.Name != "" {
		text.WriteString(" " + declared.Name)
	}
	text.WriteString(": " + declared.Text)
	if declared.Source == contracts.SourceExpectation || declared.Source == contracts.SourceGate {
		if declared.Enforced {
			text.WriteString(" (enforced)")
		} else {
			text.WriteString(" (warns only)")
		}
	}
	return text.String()
}
